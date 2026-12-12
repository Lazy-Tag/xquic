/**
 * @copyright Copyright (c) 2022, Alibaba Group Holding Limited
 */

#include "xqc_weight_stream_internal.h"

/* Queue ownership, allocation weights, and policy dispatch. */

static double
xqc_qoe_allocation_weight(uint64_t ratio)
{
    return xqc_min((double)ratio / 1e3, 1.0);
}

static uint64_t
xqc_conn_qoe_stream_size(const xqc_conn_qoe_state_t *qoe_state)
{
    if (qoe_state->stream_size > XQC_QOE_MAX_STREAM) {
        return XQC_QOE_MAX_STREAM;
    }

    return qoe_state->stream_size;
}

static xqc_bool_t
xqc_conn_qoe_packet_belongs_to_stream(const xqc_packet_out_t *packet_out,
                                      xqc_stream_id_t stream_id)
{
    if (!packet_out
        || !(packet_out->po_frame_types & XQC_FRAME_BIT_STREAM)
        || (packet_out->po_frame_types
            & ~(XQC_FRAME_BIT_STREAM | XQC_FRAME_BIT_PADDING)))
    {
        return XQC_FALSE;
    }

    xqc_bool_t found = XQC_FALSE;
    for (uint32_t i = 0; i < XQC_MAX_STREAM_FRAME_IN_PO; ++i) {
        const xqc_po_stream_frame_t *frame = &packet_out->po_stream_frames[i];
        if (!frame->ps_is_used) {
            break;
        }
        if (frame->ps_stream_id != stream_id) {
            return XQC_FALSE;
        }
        found = XQC_TRUE;
    }

    return found;
}

static void
xqc_conn_qoe_sync_send_queues(xqc_connection_t *conn, xqc_bool_t qoe_enabled)
{
    if (!conn || conn->conn_type != XQC_CONN_TYPE_SERVER
        || !conn->conn_send_queue)
    {
        return;
    }

    xqc_list_head_t *pos, *next;
    xqc_stream_t *stream;
    if (!qoe_enabled) {
        xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
            stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
            xqc_list_head_t *packet_pos, *packet_next;
            xqc_list_for_each_safe(packet_pos, packet_next,
                                   &stream->stream_send_queue)
            {
                xqc_send_queue_move_to_tail(
                    packet_pos, &conn->conn_send_queue->sndq_send_packets);
            }
        }
        memset(&conn->conn_qoe_sched, 0, sizeof(conn->conn_qoe_sched));
        return;
    }

    xqc_list_for_each_safe(pos, next,
                           &conn->conn_send_queue->sndq_send_packets)
    {
        xqc_packet_out_t *packet_out =
            xqc_list_entry(pos, xqc_packet_out_t, po_list);
        xqc_stream_id_t stream_id = packet_out->po_stream_id;
        stream = xqc_find_stream_by_id(stream_id, conn->streams_hash);
        if (!xqc_conn_qoe_stream_available(stream)
            || !xqc_conn_qoe_packet_belongs_to_stream(packet_out, stream_id))
        {
            continue;
        }

        xqc_send_queue_move_to_tail(pos, &stream->stream_send_queue);
    }
}

static xqc_bool_t
xqc_conn_qoe_state_has_stream(const xqc_conn_qoe_state_t *qoe_state,
                              uint64_t stream_id)
{
    uint64_t stream_size = xqc_conn_qoe_stream_size(qoe_state);
    for (uint64_t i = 0; i < stream_size; i++) {
        if (qoe_state->stream_ids[i] == stream_id) {
            return XQC_TRUE;
        }
    }

    return XQC_FALSE;
}

static xqc_bool_t
xqc_conn_qoe_has_video_stream(xqc_connection_t *conn)
{
    if (!conn || conn->conn_type != XQC_CONN_TYPE_SERVER) {
        return XQC_FALSE;
    }

    xqc_list_head_t *pos, *next;
    xqc_stream_t *stream;
    xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
        stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
        if (xqc_conn_qoe_stream_available(stream)
            && stream->qoe_video_index >= 0)
        {
            return XQC_TRUE;
        }
    }

    return XQC_FALSE;
}

static xqc_bool_t
xqc_conn_apply_qoe_video_weights(xqc_connection_t *conn,
                                 const xqc_conn_qoe_state_t *qoe_state)
{
    xqc_list_head_t *pos, *next;
    xqc_stream_t *stream;
    uint64_t stream_size = xqc_conn_qoe_stream_size(qoe_state);
    xqc_stream_t *head_streams[XQC_QOE_MAX_STREAM] = {0};
    double weights[XQC_QOE_MAX_STREAM] = {0.0};

    for (uint64_t i = 0; i < stream_size; i++) {
        weights[i] = xqc_qoe_allocation_weight(qoe_state->ratios[i]);
    }

    /* Keep availability/head checks in one stream-list pass per allocation. */
    xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
        stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
        if (xqc_conn_qoe_stream_available(stream)) {
            stream->stream_weight = 0.0;
            for (uint64_t i = 0; i < stream_size; i++) {
                if (stream->qoe_video_index != (int)qoe_state->stream_ids[i]
                    || !xqc_stream_qoe_video_is_head(stream))
                {
                    continue;
                }
                if (!head_streams[i]
                    || stream->stream_stats.create_time
                           < head_streams[i]->stream_stats.create_time
                    || (stream->stream_stats.create_time
                            == head_streams[i]->stream_stats.create_time
                        && stream->stream_id < head_streams[i]->stream_id))
                {
                    head_streams[i] = stream;
                }
            }
        }
    }

    for (uint64_t i = 0; i < stream_size; i++) {
        if (head_streams[i]) {
            head_streams[i]->stream_weight = weights[i];
        }
    }

    return stream_size > 0 ? XQC_TRUE : XQC_FALSE;
}

static xqc_bool_t
xqc_conn_apply_qoe_stream_weights(xqc_connection_t *conn)
{
    xqc_list_head_t *pos, *next;
    xqc_stream_t *stream;

    xqc_conn_qoe_state_t qoe_state = conn->conn_qoe_state;
    uint64_t stream_size = xqc_conn_qoe_stream_size(&qoe_state);
    double assigned_sum = 0.0;

    if (xqc_conn_qoe_has_video_stream(conn)) {
        return xqc_conn_apply_qoe_video_weights(conn, &qoe_state);
    }

    xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
        stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
        if (!xqc_conn_qoe_stream_available(stream)) {
            continue;
        }

        stream->stream_weight = 0.0;
    }

    for (uint64_t i = 0; i < stream_size; i++) {
        stream = xqc_find_stream_by_id(qoe_state.stream_ids[i], conn->streams_hash);
        if (xqc_conn_qoe_stream_available(stream)) {
            double weight = xqc_qoe_allocation_weight(qoe_state.ratios[i]);
            stream->stream_weight = weight;
            assigned_sum += weight;
        }
    }

    if (conn->conn_type == XQC_CONN_TYPE_SERVER && assigned_sum < 1.0) {
        uint32_t unassigned = 0;
        xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
            stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
            if (!xqc_conn_qoe_stream_available(stream)) {
                continue;
            }
            if (!xqc_conn_qoe_state_has_stream(&qoe_state, stream->stream_id)) {
                unassigned++;
            }
        }

        if (unassigned > 0) {
            double residual = 1.0 - assigned_sum;
            double residual_weight = residual / (double)unassigned;
            if (residual_weight > XQC_QOE_EPS) {
                xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
                    stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
                    if (!xqc_conn_qoe_stream_available(stream)) {
                        continue;
                    }
                    if (!xqc_conn_qoe_state_has_stream(&qoe_state,
                                                       stream->stream_id))
                    {
                        stream->stream_weight = residual_weight;
                    }
                }
            }
        }
    }

    return stream_size > 0 ? XQC_TRUE : XQC_FALSE;
}

void
xqc_conn_weighted_stream_schedule(xqc_connection_t *conn)
{
    if (!conn) {
        return;
    }

    xqc_bool_t qoe_enabled =
        xqc_conn_qoe_stream_size(&conn->conn_qoe_state) > 0;
    xqc_conn_qoe_sync_send_queues(conn, qoe_enabled);
    xqc_bool_t has_qoe = xqc_conn_apply_qoe_stream_weights(conn);
    xqc_bool_t use_ds_paths = XQC_FALSE;
    int qoe_scheduled = 0;
    if (has_qoe) {
        xqc_qoe_sched_sync(conn);
    }

    xqc_stream_t *sendable[XQC_QOE_MAX_STREAM];
    if (has_qoe && conn->conn_type == XQC_CONN_TYPE_SERVER
        && conn->conn_settings.mp_scheduler_t
        && xqc_conn_qoe_collect_sendable_streams(conn, sendable) > 1
        && xqc_ds_compute_path_ratios(conn) == 0)
    {
        use_ds_paths = XQC_TRUE;
        qoe_scheduled = xqc_ds_schedule(conn);
    } else {
        xqc_conn_qoe_clear_all_path_ratios(conn);
        qoe_scheduled = xqc_wrr_schedule(conn, 0);
    }

    if (qoe_enabled && qoe_scheduled <= 0)
    {
        char fallback_diag[768] = {0};
        if (XQC_QOE_SCHED_DEBUG_LOG
            && conn->conn_type == XQC_CONN_TYPE_SERVER)
        {
            xqc_conn_qoe_build_zero_sched_diag(conn, fallback_diag,
                                               sizeof(fallback_diag));
        }
        uint32_t drained = xqc_conn_qoe_drain_old_backlog(
            conn, UINT32_MAX, use_ds_paths);
        xqc_conn_qoe_fill_zero_weight_backlog(conn, UINT32_MAX - drained);
        if (XQC_QOE_SCHED_DEBUG_LOG
            && drained > 0 && conn->conn_type == XQC_CONN_TYPE_SERVER)
        {
            char ts[32];
            xqc_conn_qoe_sched_log_timestamp(ts, sizeof(ts));
            xqc_log(conn->log, XQC_LOG_REPORT,
                   "|[%s SERVER QoE Fallback] drain_old_backlog"
                   " version=%ui packets=%ud qoe_scheduled=%d"
                   " has_qoe=%d %s|",
                   ts,
                   conn->conn_qoe_state.allocation_version,
                   drained, qoe_scheduled, has_qoe ? 1 : 0,
                   fallback_diag);
        }
    }
}
