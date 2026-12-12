/**
 * @copyright Copyright (c) 2022, Alibaba Group Holding Limited
 */

#include "xqc_weight_stream_internal.h"

/* DS path-local soft byte credits and path execution. */

static void
xqc_ds_path_weights(xqc_qoe_active_set_t *active, const xqc_path_ctx_t *path)
{
    double total = 0.0;
    for (uint32_t a = 0; a < active->n; ++a) {
        xqc_stream_t *stream = active->streams[a];
        double ratio = stream->stream_path_ratios[path->path_id];
        double weight = ratio > XQC_QOE_EPS ? stream->stream_weight * ratio : 0.0;
        active->weights[a] = weight > XQC_QOE_EPS ? weight : 0.0;
        total += active->weights[a];
    }
    if (!(total > XQC_QOE_EPS)) {
        /* A zero target fraction never excludes an otherwise active stream. */
        for (uint32_t a = 0; a < active->n; ++a) {
            active->weights[a] = active->streams[a]->stream_weight;
            total += active->weights[a];
        }
    }
    active->total_weight = total;
}

xqc_stream_t *
xqc_ds_pick_stream(xqc_connection_t *conn, xqc_path_ctx_t *path,
    uint32_t excluded_mask, int *sched_idx)
{
    *sched_idx = -1;
    xqc_qoe_active_set_t active;
    xqc_qoe_collect_active(conn, excluded_mask, NULL, &active);
    xqc_ds_path_weights(&active, path);
    if (!(active.total_weight > XQC_QOE_EPS)) {
        return NULL;
    }

    uint32_t quantum = xqc_qoe_packet_quantum(conn);
    double *credit = conn->conn_qoe_sched.deficit[path->path_id];
    xqc_stream_t *best = NULL;
    double best_score = 0.0;
    for (uint32_t a = 0; a < active.n; ++a) {
        uint32_t i = active.indices[a];
        double score = credit[i] + quantum * active.weights[a] / active.total_weight;
        if (!best || score > best_score) {
            best = active.streams[a];
            best_score = score;
            *sched_idx = (int)i;
        }
    }
    return best;
}

static int
xqc_ds_schedule_path(xqc_connection_t *conn, xqc_path_ctx_t *path,
    uint32_t packet_limit)
{
    if (!conn) {
        return 0;
    }
    uint64_t budget = xqc_conn_qoe_path_send_budget(path);
    uint64_t bytes_total = 0;
    int scheduled = 0;
    while (bytes_total < budget
           && (packet_limit == 0 || (uint32_t)scheduled < packet_limit))
    {
        uint32_t excluded = 0;
        for (;;) {
            int idx;
            xqc_stream_t *stream = xqc_ds_pick_stream(conn, path, excluded, &idx);
            if (!stream) {
                return scheduled;
            }
            uint32_t bytes = 0;
            int ret = xqc_conn_schedule_packets_limited(conn,
                &stream->stream_send_queue, XQC_TRUE, XQC_SEND_TYPE_NORMAL,
                path, 1, &bytes);
            if (ret < 0) {
                return scheduled;
            }
            if (ret == 0) {
                excluded |= 1U << (uint32_t)idx;
                continue;
            }
            if (bytes == 0) {
                bytes = xqc_qoe_packet_quantum(conn);
            }
            xqc_conn_qoe_record_path_bytes(conn, stream, path, bytes);
            xqc_conn_qoe_log_scheduled_packets(conn, stream, path, ret, bytes, "qoe");
            bytes_total += bytes;
            scheduled += ret;
            break;
        }
    }
    return scheduled;
}

void
xqc_conn_qoe_record_path_bytes(xqc_connection_t *conn,
                               xqc_stream_t *sent_stream,
                               xqc_path_ctx_t *path, uint32_t bytes)
{
    if (!path || path->path_id >= XQC_MAX_PATHS_COUNT || bytes == 0) {
        return;
    }
    xqc_conn_qoe_sched_t *sched = &conn->conn_qoe_sched;
    int sent_idx = xqc_conn_qoe_sched_find_stream(sched, sent_stream->stream_id);
    if (sent_idx < 0) {
        return;
    }
    xqc_qoe_active_set_t active;
    xqc_qoe_collect_active(conn, 0, sent_stream, &active);
    xqc_ds_path_weights(&active, path);
    uint32_t p = (uint32_t)path->path_id;
    if (active.total_weight > XQC_QOE_EPS) {
        for (uint32_t a = 0; a < active.n; ++a) {
            sched->deficit[p][active.indices[a]] +=
                (double)bytes * active.weights[a] / active.total_weight;
        }
    }

    sched->deficit[p][sent_idx] -= (double)bytes;
}

xqc_bool_t
xqc_conn_qoe_path_available(const xqc_path_ctx_t *path)
{
    return path
           && path->path_id < XQC_MAX_PATHS_COUNT
           && path->path_state == XQC_PATH_STATE_ACTIVE
           && path->app_path_status != XQC_APP_PATH_STATUS_FROZEN;
}

uint64_t
xqc_conn_qoe_path_send_budget(const xqc_path_ctx_t *path)
{
    if (!xqc_conn_qoe_path_available(path) || !path->path_send_ctl) {
        return 0;
    }

    xqc_send_ctl_t *ctl = path->path_send_ctl;
    if (!ctl->ctl_cong || !ctl->ctl_cong_callback
        || !ctl->ctl_cong_callback->xqc_cong_ctl_get_cwnd)
    {
        return 0;
    }

    uint64_t cwnd =
        ctl->ctl_cong_callback->xqc_cong_ctl_get_cwnd(ctl->ctl_cong);
    uint64_t used = (uint64_t)path->path_schedule_bytes
                    + ctl->ctl_bytes_in_flight;
    return cwnd > used ? cwnd - used : 0;
}

static xqc_path_ctx_t *
xqc_conn_qoe_find_path_by_id(xqc_connection_t *conn, uint64_t path_id)
{
    xqc_list_head_t *pos, *next;
    xqc_path_ctx_t *path;
    xqc_list_for_each_safe(pos, next, &conn->conn_paths_list) {
        path = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
        if (path->path_id == path_id) {
            return path;
        }
    }

    return NULL;
}

static xqc_bool_t
xqc_conn_qoe_zero_weight_stream_better(xqc_stream_t *stream,
                                       xqc_stream_t *best)
{
    if (!best) {
        return XQC_TRUE;
    }

    if (stream->qoe_video_index != best->qoe_video_index) {
        return stream->qoe_video_index < best->qoe_video_index;
    }

    if (stream->stream_stats.create_time != best->stream_stats.create_time) {
        return stream->stream_stats.create_time < best->stream_stats.create_time;
    }

    return stream->stream_id < best->stream_id;
}

static xqc_stream_t *
xqc_conn_qoe_pick_zero_weight_head_stream(xqc_connection_t *conn)
{
    xqc_stream_t *best = NULL;
    xqc_list_head_t *pos, *next;
    xqc_stream_t *stream;

    xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
        stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
        if (!xqc_conn_qoe_stream_available(stream)
            || stream->qoe_video_index < 0
            || stream->stream_weight > XQC_QOE_EPS
            || !xqc_stream_qoe_video_is_head(stream)
            || xqc_list_empty(&stream->stream_send_queue))
        {
            continue;
        }

        if (xqc_conn_qoe_zero_weight_stream_better(stream, best)) {
            best = stream;
        }
    }

    return best;
}

double
xqc_conn_qoe_data_owd_us(const xqc_path_ctx_t *path)
{
    if (!path || !path->path_send_ctl) {
        return 0.0;
    }

    xqc_owd_t peer_data_owd = 0;
    if (xqc_send_ctl_get_peer_data_owd(
            path->path_send_ctl, xqc_monotonic_timestamp(), &peer_data_owd))
    {
        return (double)peer_data_owd;
    }

    double srtt = (double)path->path_send_ctl->ctl_srtt;
    double ack_owd = (double)path->path_ack_owd;
    if (!(srtt > 0.0)) {
        return 0.0;
    }

    if (ack_owd > 0.0 && ack_owd < srtt) {
        return srtt - ack_owd;
    }

    return srtt / 2.0;
}

static uint32_t
xqc_conn_qoe_collect_paths_by_owd(xqc_connection_t *conn,
                                  xqc_path_ctx_t **paths)
{
    if (!conn || !paths) {
        return 0;
    }

    uint32_t count = 0;
    xqc_list_head_t *pos, *next;
    xqc_path_ctx_t *path;
    xqc_list_for_each_safe(pos, next, &conn->conn_paths_list) {
        if (count >= XQC_MAX_PATHS_COUNT) {
            break;
        }

        path = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
        if (xqc_conn_qoe_path_available(path)) {
            paths[count++] = path;
        }
    }

    for (uint32_t i = 1; i < count; ++i) {
        xqc_path_ctx_t *key = paths[i];
        double key_owd = xqc_conn_qoe_data_owd_us(key);
        uint32_t j = i;
        while (j > 0
               && xqc_conn_qoe_data_owd_us(paths[j - 1]) < key_owd)
        {
            paths[j] = paths[j - 1];
            j--;
        }
        paths[j] = key;
    }

    return count;
}

uint32_t
xqc_conn_qoe_fill_zero_weight_backlog(xqc_connection_t *conn,
                                      uint32_t packet_budget)
{
    if (!conn || packet_budget == 0
        || conn->conn_type != XQC_CONN_TYPE_SERVER
        || !conn->conn_settings.mp_scheduler_t)
    {
        return 0;
    }

    uint32_t scheduled = 0;
    xqc_path_ctx_t *paths[XQC_MAX_PATHS_COUNT];
    uint32_t path_count = xqc_conn_qoe_collect_paths_by_owd(conn, paths);
    xqc_bool_t progressed;

    do {
        progressed = XQC_FALSE;
        for (uint32_t i = 0; i < path_count; ++i) {
            xqc_path_ctx_t *path = paths[i];
            while (scheduled < packet_budget
                   && (xqc_conn_qoe_path_send_budget(path) > 0))
            {
                xqc_stream_t *stream =
                    xqc_conn_qoe_pick_zero_weight_head_stream(conn);
                if (!stream) {
                    return scheduled;
                }

                uint32_t scheduled_bytes = 0;
                int ret = xqc_conn_schedule_packets_limited(
                    conn, &stream->stream_send_queue, XQC_TRUE,
                    XQC_SEND_TYPE_NORMAL, path, 1, &scheduled_bytes);
                if (ret <= 0) {
                    break;
                }

                if (scheduled_bytes == 0) {
                    scheduled_bytes = xqc_qoe_packet_quantum(conn);
                }

                xqc_conn_qoe_log_scheduled_packets(conn, stream, path, ret,
                                                   scheduled_bytes, "zero");
                scheduled += (uint32_t)ret;
                progressed = XQC_TRUE;
            }

            if (scheduled >= packet_budget) {
                return scheduled;
            }
        }
    } while (progressed);

    return scheduled;
}

xqc_path_ctx_t *
xqc_conn_qoe_ratio_fallback_path(xqc_connection_t *conn,
                                 xqc_stream_t *stream)
{
    if (!(stream->stream_weight > XQC_QOE_EPS)) {
        return NULL;
    }

    xqc_path_ctx_t *best_path = NULL;
    double best_ratio = 0.0;
    uint32_t path_count = XQC_MAX_PATHS_COUNT < 2 ? XQC_MAX_PATHS_COUNT : 2;
    for (uint32_t path_id = 0; path_id < path_count; ++path_id) {
        double ratio = stream->stream_path_ratios[path_id];
        xqc_path_ctx_t *path = xqc_conn_qoe_find_path_by_id(conn, path_id);
        if (xqc_conn_qoe_path_send_budget(path) == 0) {
            continue;
        }

        if (!best_path || ratio > best_ratio + XQC_QOE_EPS
            || (fabs(ratio - best_ratio) <= XQC_QOE_EPS
                && xqc_conn_qoe_data_owd_us(path)
                   < xqc_conn_qoe_data_owd_us(best_path)))
        {
            best_path = path;
            best_ratio = ratio;
        }
    }

    return best_path;
}

int
xqc_ds_schedule(xqc_connection_t *conn)
{
    if (!conn) {
        return 0;
    }

#if XQC_QOE_DS_REORDER_SEND
    int arrival_scheduled = xqc_ds_arrival_schedule(conn);
    if (arrival_scheduled >= 0) {
        return arrival_scheduled;
    }
#endif

    return xqc_ds_schedule_fifo(conn);
}

int
xqc_ds_schedule_fifo(xqc_connection_t *conn)
{
    if (!conn) return 0;

    xqc_path_ctx_t *paths[XQC_MAX_PATHS_COUNT];
    uint32_t count = xqc_conn_qoe_collect_paths_by_owd(conn, paths);

    int scheduled = 0;
    for (;;) {
        xqc_bool_t progressed = XQC_FALSE;
        for (uint32_t i = 0; i < count; ++i) {
            int ret = xqc_ds_schedule_path(
                conn, paths[i], 0);
            if (ret > 0) {
                scheduled += ret;
                progressed = XQC_TRUE;
            }
        }

        if (!progressed) {
            break;
        }
    }

    return scheduled;
}
