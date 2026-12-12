/** DS split-stream assignment in predicted receive order. */
#include "xqc_weight_stream_internal.h"

#if XQC_QOE_DS_REORDER_SEND

typedef struct {
    xqc_path_ctx_t *path;
    double bandwidth; /* bytes/s, same capacity input as ERB */
    double owd_us;
    uint32_t excluded;
} xqc_ds_arrival_path_t;

static xqc_bool_t
xqc_ds_arrival_has_split(xqc_connection_t *conn,
    const xqc_ds_arrival_path_t *paths)
{
    xqc_qoe_active_set_t active;
    xqc_qoe_collect_active(conn, 0, NULL, &active);
    for (uint32_t i = 0; i < active.n; ++i) {
        xqc_stream_t *s = active.streams[i];
        if (s->stream_path_ratios[paths[0].path->path_id] > XQC_QOE_EPS
            && s->stream_path_ratios[paths[1].path->path_id] > XQC_QOE_EPS)
        {
            return XQC_TRUE;
        }
    }
    return XQC_FALSE;
}

/* Only ordinary original STREAM packets may use the arrival model. Preserve
 * path-bound/control/recovery/FEC packets' existing handling. */
static xqc_bool_t
xqc_ds_arrival_packet(const xqc_packet_out_t *po, const xqc_stream_t *stream)
{
    return po->po_used_size > 0 && po->po_stream_id == stream->stream_id
        && (po->po_frame_types & XQC_FRAME_BIT_STREAM)
        && !(po->po_frame_types & ~(XQC_FRAME_BIT_STREAM | XQC_FRAME_BIT_PADDING))
        && po->po_path_flag == 0 && po->po_origin == NULL
        && !(po->po_flag & (XQC_POF_RETRANSED | XQC_POF_RESEND
                           | XQC_POF_REINJECTED_REPLICA | XQC_POF_USE_FEC));
}

/* A successful call assigns to path_schedule_buf; it does not send to the
 * socket. Merge those path FIFO slots by finish-time + OWD and consume each
 * stream FIFO in that order. The resulting path queues carry interleaved
 * offsets: a slow path can transmit a later offset before the fast path's
 * lower offsets finish transmission, with ordered arrivals under the model.
 *
 * We commit each prefix before considering a suffix. No speculative fast-path
 * reservation, detached packet, persistent plan, or delayed-send timer exists.
 * Every slot uses the real DS credit winner, including competing whole streams,
 * and successful bytes immediately update both the queue and normal credits.
 * This avoids reserving a prefix against a window another video will consume.
 */
int
xqc_ds_arrival_schedule(xqc_connection_t *conn)
{
    xqc_ds_arrival_path_t paths[2];
    uint32_t count = 0;
    xqc_usec_t now = xqc_monotonic_timestamp();
    xqc_list_head_t *pos;
    xqc_list_for_each(pos, &conn->conn_paths_list) {
        xqc_path_ctx_t *path = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
        if (!xqc_conn_qoe_path_available(path)) continue;
        if (count == 2 || !path->path_send_ctl) return -1;
        double bw = xqc_conn_qoe_path_bw_bytesps(path);
        double owd = xqc_conn_qoe_data_owd_us(path);
        if (!(bw > 0.0) || !isfinite(bw) || !(owd > 0.0) || !isfinite(owd)) {
            return -1;
        }
        /* A pacing rate below capacity limits the queue's service rate too. */
        if (path->path_send_ctl->ctl_pacing.pacing_on) {
            uint64_t pacing = xqc_send_ctl_get_pacing_rate(path->path_send_ctl);
            if (pacing > 0 && (double)pacing < bw) bw = (double)pacing;
            xqc_timer_manager_t *timers = &path->path_send_ctl->path_timer_manager;
            if (xqc_timer_is_set(timers, XQC_TIMER_PACING)
                && timers->timer[XQC_TIMER_PACING].expire_time > now)
            {
                owd += (double)(timers->timer[XQC_TIMER_PACING].expire_time - now);
            }
        }
        paths[count++] = (xqc_ds_arrival_path_t){path, bw, owd, 0};
    }
    if (count != 2 || !xqc_ds_arrival_has_split(conn, paths)
        || conn->conn_settings.enable_encode_fec)
    {
        return -1;
    }

    int scheduled = 0;
    double last_arrival[XQC_QOE_MAX_STREAM] = {0};
    for (;;) {
        xqc_stream_t *best_stream = NULL;
        int best_path = -1, best_idx = -1;
        double best_arrival = 0.0, best_lead = 0.0;
        for (uint32_t p = 0; p < count; ++p) {
            xqc_path_ctx_t *path = paths[p].path;
            for (;;) {
                int idx;
                xqc_stream_t *stream = xqc_ds_pick_stream(
                    conn, path, paths[p].excluded, &idx);
                if (!stream) break;
                xqc_packet_out_t *po = xqc_list_entry(
                    stream->stream_send_queue.next, xqc_packet_out_t, po_list);
                if (!xqc_ds_arrival_packet(po, stream)) {
                    /* Nothing detached or reserved: FIFO can resume safely. */
                    return scheduled ? scheduled + xqc_ds_schedule_fifo(conn) : -1;
                }
                uint64_t budget = xqc_conn_qoe_path_send_budget(path);
                uint64_t used = (uint64_t)path->path_schedule_bytes
                    + path->path_send_ctl->ctl_bytes_in_flight;
                if (conn->conn_settings.so_sndbuf > 0) {
                    uint64_t cap = conn->conn_settings.so_sndbuf;
                    budget = xqc_min(budget, cap > used ? cap - used : 0);
                }
                if (po->po_used_size > budget) {
                    paths[p].excluded |= 1U << (uint32_t)idx;
                    continue;
                }
                double arrival = paths[p].owd_us
                    + ((double)path->path_schedule_bytes + po->po_used_size)
                        * 1000000.0 / paths[p].bandwidth;
                /* A short tail can fit an earlier slot than the preceding
                 * full packet. Prefer a non-inverting slot; if all available
                 * slots invert, minimize the lead rather than stalling. */
                double lead = xqc_max(0.0, last_arrival[idx] - arrival);
                if (best_path < 0 || lead < best_lead
                    || (lead == best_lead && arrival < best_arrival)
                    || (lead == best_lead && arrival == best_arrival
                        && path->path_id < paths[best_path].path->path_id))
                {
                    best_path = (int)p;
                    best_stream = stream;
                    best_idx = idx;
                    best_arrival = arrival;
                    best_lead = lead;
                }
                break;
            }
        }
        if (best_path < 0) return scheduled;
        xqc_path_ctx_t *path = paths[best_path].path;
        uint32_t bytes = 0;
        int ret = xqc_conn_schedule_packets_limited(conn,
            &best_stream->stream_send_queue, XQC_TRUE, XQC_SEND_TYPE_NORMAL,
            path, 1, &bytes);
        if (ret < 0) return scheduled;
        if (ret == 0) {
            paths[best_path].excluded |= 1U << (uint32_t)best_idx;
            continue;
        }
        if (!bytes) bytes = xqc_qoe_packet_quantum(conn);
        double committed_arrival = paths[best_path].owd_us
            + (double)path->path_schedule_bytes * 1000000.0
                / paths[best_path].bandwidth;
        last_arrival[best_idx] = xqc_max(last_arrival[best_idx], committed_arrival);
        xqc_conn_qoe_record_path_bytes(conn, best_stream, path, bytes);
        xqc_conn_qoe_log_scheduled_packets(conn, best_stream, path,
            ret, bytes, "ds-arrival");
        scheduled += ret;
        /* New queue heads can fit a path that rejected the previous head. */
        for (uint32_t p = 0; p < count; ++p) paths[p].excluded = 0;
    }
}

#endif
