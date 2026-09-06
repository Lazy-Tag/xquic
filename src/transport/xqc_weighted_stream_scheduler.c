/**
 * @copyright Copyright (c) 2022, Alibaba Group Holding Limited
 */

#include "src/transport/xqc_weighted_stream_scheduler.h"

#include "src/common/xqc_config.h"
#include "src/transport/xqc_packet_out.h"
#include "src/transport/xqc_send_queue.h"
#include "src/transport/xqc_send_ctl.h"
#include "src/transport/xqc_stream.h"

#include <stdio.h>
#include <sys/time.h>
#include <time.h>

#include <limits.h>
#include <math.h>
#include <stdarg.h>
#include <stdint.h>
#include <string.h>

#define XQC_QOE_ERB_TIE_EPS 1e-9
#define XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO 0.15
#define XQC_QOE_CHOICE_SPLIT UINT64_MAX
#define XQC_QOE_CHOICE_UNKNOWN (UINT64_MAX - 1)

enum {
    XQC_QOE_SCHED_PACKET_LOG = 0,
    XQC_QOE_SCHED_PACKET_LOG_EVERY = 1,
};

static void
xqc_conn_qoe_sched_log_timestamp(char *buf, size_t len)
{
    struct timeval tv;
    struct tm tm_buf;

    gettimeofday(&tv, NULL);
    localtime_r(&tv.tv_sec, &tm_buf);
    snprintf(buf, len, "%02d:%02d:%06ld",
             tm_buf.tm_min, tm_buf.tm_sec, (long)tv.tv_usec);
}

static void
xqc_conn_qoe_diag_append(char *buf, size_t len, size_t *off,
                         const char *fmt, ...)
{
    if (!buf || !off || *off >= len) {
        return;
    }

    va_list args;
    va_start(args, fmt);
    int n = vsnprintf(buf + *off, len - *off, fmt, args);
    va_end(args);

    if (n < 0) {
        return;
    }
    if ((size_t)n >= len - *off) {
        *off = len - 1;
        return;
    }
    *off += (size_t)n;
}

static void
xqc_conn_qoe_log_scheduled_packets(xqc_connection_t *conn,
                                   xqc_stream_t *stream,
                                   xqc_path_ctx_t *path,
                                   int packets, uint32_t bytes,
                                   const char *mode)
{
    static uint64_t log_seq = 0;

    if (!XQC_QOE_SCHED_PACKET_LOG
        || !conn || !stream || conn->conn_type != XQC_CONN_TYPE_SERVER
        || packets <= 0)
    {
        return;
    }

    log_seq++;
    if (XQC_QOE_SCHED_PACKET_LOG_EVERY > 1
        && log_seq % XQC_QOE_SCHED_PACKET_LOG_EVERY != 0)
    {
        return;
    }

    char ts[32];
    char path_buf[32];
    double path_ratio = 1.0;
    xqc_conn_qoe_sched_log_timestamp(ts, sizeof(ts));
    if (path) {
        snprintf(path_buf, sizeof(path_buf), "%llu",
                 (unsigned long long)path->path_id);
        if (path->path_id < XQC_MAX_PATHS_COUNT) {
            path_ratio = stream->stream_path_ratios[path->path_id];
        }
    } else {
        snprintf(path_buf, sizeof(path_buf), "any");
    }

    xqc_log(conn->log, XQC_LOG_REPORT,
           "|[%s SERVER QoE Sched] mode=%s version=%ui stream=%ui"
           " path=%s packets=%d bytes=%ud weight=%.3f path_ratio=%.3f|",
           ts, mode ? mode : "qoe",
           conn->conn_qoe_state.allocation_version,
           stream->stream_id, path_buf, packets, bytes,
           stream->stream_weight, path_ratio);
}

static double
xqc_qoe_split_erb_cost(double wj, double alpha,
                       double B_total_bytesps, double delta_d,
                       double pkt_size, uint64_t remaining_packets)
{
    if (!(B_total_bytesps > 0.0) || !(delta_d > 0.0)
        || !(pkt_size > 0.0))
    {
        return 0.0;
    }

    double mj_d = (wj * B_total_bytesps * delta_d) / pkt_size;
    if (!(mj_d > 0.0)) {
        return 0.0;
    }

    uint64_t mj = (uint64_t)mj_d;
    if (remaining_packets > 0 && mj > remaining_packets) {
        mj = remaining_packets;
    }
    if (mj == 0) {
        return 0.0;
    }

    if (alpha <= XQC_QOE_EPS || (1.0 - alpha) <= XQC_QOE_EPS) {
        return 0.0;
    }

    double denom = 1.0 - alpha;
    double one_minus_a_pow_m = -expm1((double)mj * log(alpha));
    double cost = (double)mj * alpha
                  - (alpha * one_minus_a_pow_m / denom);

    return cost >= 0.0 ? cost : 0.0;
}

static double
xqc_qoe_candidate_erb_cost(const xqc_qoe_stream_item_t *items, size_t n,
                           const double *alpha,
                           double B_total_bytesps, double delta_d,
                           double pkt_size, xqc_bool_t alpha0_is_fast)
{
    if (!items || !alpha || n == 0) {
        return XQC_QOE_MAX;
    }

    double cost = 0.0;
    for (size_t i = 0; i < n; ++i) {
        double alpha_fast = alpha0_is_fast ? alpha[i] : 1.0 - alpha[i];
        cost += xqc_qoe_split_erb_cost(items[i].w, alpha_fast,
                                       B_total_bytesps, delta_d,
                                       pkt_size,
                                       items[i].remaining_packets);
    }

    return cost;
}

static uint64_t
xqc_qoe_choice_from_alpha(double alpha, uint64_t ratio_path_id,
                          uint64_t other_path_id)
{
    if (alpha <= XQC_QOE_EPS) {
        return other_path_id;
    }
    if ((1.0 - alpha) <= XQC_QOE_EPS) {
        return ratio_path_id;
    }
    return XQC_QOE_CHOICE_SPLIT;
}

static uint64_t
xqc_qoe_stream_choice_by_path_id(const xqc_stream_t *stream)
{
    uint64_t path_id = XQC_QOE_CHOICE_UNKNOWN;

    if (!stream) {
        return path_id;
    }

    for (uint32_t i = 0; i < XQC_MAX_PATHS_COUNT; ++i) {
        double r = stream->stream_path_ratios[i];
        if (!(r > XQC_QOE_EPS)) {
            continue;
        }
        if ((1.0 - r) <= XQC_QOE_EPS
            && path_id == XQC_QOE_CHOICE_UNKNOWN)
        {
            path_id = i;
            continue;
        }
        return XQC_QOE_CHOICE_SPLIT;
    }

    return path_id;
}

static double
xqc_qoe_candidate_delta(const xqc_qoe_stream_item_t *items, size_t n,
                        const double *alpha, const uint64_t *old_choice,
                        uint64_t ratio_path_id,
                        uint64_t other_path_id)
{
    double delta = 0.0;
    for (size_t i = 0; i < n; ++i) {
        if (old_choice[i] == XQC_QOE_CHOICE_UNKNOWN) {
            continue;
        }

        uint64_t choice = xqc_qoe_choice_from_alpha(alpha[i], ratio_path_id,
                                                    other_path_id);

        if (choice != old_choice[i]) {
            delta += items[i].w;
        }
    }
    return delta;
}

static double
xqc_qoe_candidate_path0_share(const xqc_qoe_stream_item_t *items, size_t n,
                              const double *alpha)
{
    double share = 0.0;
    for (size_t i = 0; i < n; ++i) {
        share += items[i].w * alpha[i];
    }
    return share;
}

static xqc_bool_t
xqc_qoe_build_whole_candidate(const xqc_qoe_stream_item_t *items, size_t n,
                              uint64_t mask, double target_ratio,
                              double horizon_bytes, double pkt_size,
                              double *alpha)
{
    for (size_t i = 0; i < n; ++i) {
        alpha[i] = mask & ((uint64_t)1 << i) ? 1.0 : 0.0;
    }

    double balance_error_bytes = fabs(
        xqc_qoe_candidate_path0_share(items, n, alpha) - target_ratio)
        * horizon_bytes;
    return balance_error_bytes <= pkt_size + XQC_QOE_ERB_TIE_EPS;
}

static xqc_bool_t
xqc_qoe_build_old_choice_alpha(const xqc_qoe_stream_item_t *items, size_t n,
                               const uint64_t *old_choice,
                               double target_ratio,
                               uint64_t ratio_path_id,
                               uint64_t other_path_id,
                               double B_total_bytesps,
                               double delta_d,
                               double pkt_size,
                               xqc_bool_t path0_is_fast,
                               double *old_alpha)
{
    size_t split_idx = n;
    double sum_ratio_path = 0.0;
    double base_alpha[XQC_QOE_MAX_STREAM];

    for (size_t i = 0; i < n; ++i) {
        old_alpha[i] = 0.0;
        if (old_choice[i] == ratio_path_id) {
            old_alpha[i] = 1.0;
            sum_ratio_path += items[i].w;

        } else if (old_choice[i] == other_path_id) {
            old_alpha[i] = 0.0;

        } else if (old_choice[i] == XQC_QOE_CHOICE_SPLIT) {
            if (split_idx != n) {
                return XQC_FALSE;
            }
            split_idx = i;

        } else {
            return XQC_FALSE;
        }
    }

    memcpy(base_alpha, old_alpha, n * sizeof(double));

    if (split_idx == n) {
        if (fabs(target_ratio - sum_ratio_path) <= XQC_QOE_ERB_TIE_EPS) {
            return XQC_TRUE;
        }

        double best_cost = XQC_QOE_MAX;
        double best_delta = XQC_QOE_MAX;
        double cand_alpha[XQC_QOE_MAX_STREAM];
        xqc_bool_t found = XQC_FALSE;
        for (size_t i = 0; i < n; ++i) {
            double wj = items[i].w;
            if (!(wj > XQC_QOE_EPS)) {
                continue;
            }

            double fixed_ratio = sum_ratio_path;
            if (old_choice[i] == ratio_path_id) {
                fixed_ratio -= wj;
            }

            double leftover = target_ratio - fixed_ratio;
            if (leftover < -1e-10 || leftover > wj + 1e-10) {
                continue;
            }

            memcpy(cand_alpha, base_alpha, n * sizeof(double));
            cand_alpha[i] = xqc_clamp(leftover / wj, 0.0, 1.0);
            double cost = xqc_qoe_candidate_erb_cost(
                items, n, cand_alpha, B_total_bytesps, delta_d, pkt_size,
                path0_is_fast);
            double delta = xqc_qoe_candidate_delta(
                items, n, cand_alpha, old_choice,
                ratio_path_id, other_path_id);
            if (!found
                || cost < best_cost - XQC_QOE_ERB_TIE_EPS
                || (fabs(cost - best_cost) <= XQC_QOE_ERB_TIE_EPS
                    && delta < best_delta))
            {
                memcpy(old_alpha, cand_alpha, n * sizeof(double));
                best_cost = cost;
                best_delta = delta;
                found = XQC_TRUE;
            }
        }

        return found;
    }

    double leftover = target_ratio - sum_ratio_path;
    double wj = items[split_idx].w;
    if (leftover < -1e-10 || leftover > wj + 1e-10) {
        return XQC_FALSE;
    }

    old_alpha[split_idx] = xqc_clamp(leftover / wj, 0.0, 1.0);
    return XQC_TRUE;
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
xqc_conn_qoe_stream_available(const xqc_stream_t *stream)
{
    return stream
           && !xqc_get_stream_type(stream->stream_id)
           && !stream->stream_sent_fin;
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

static xqc_stream_t *
xqc_conn_qoe_video_head_stream(xqc_connection_t *conn, int video_index)
{
    if (!conn || video_index < 0) {
        return NULL;
    }

    xqc_stream_t *best = NULL;
    xqc_list_head_t *pos, *next;
    xqc_stream_t *stream;
    xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
        stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
        if (!xqc_conn_qoe_stream_available(stream)
            || stream->qoe_video_index != video_index
            || !xqc_stream_qoe_video_is_head(stream))
        {
            continue;
        }

        if (!best
            || stream->stream_stats.create_time < best->stream_stats.create_time
            || (stream->stream_stats.create_time == best->stream_stats.create_time
                && stream->stream_id < best->stream_id))
        {
            best = stream;
        }
    }

    return best;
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
        double weight = (double)qoe_state->ratios[i] / 1e3;
        if (!isfinite(weight) || weight < 0.0) {
            weight = 0.0;
        } else if (weight > 1.0) {
            weight = 1.0;
        }
        weights[i] = weight;
    }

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
            double weight = (double)qoe_state.ratios[i] / 1e3;
            if (!isfinite(weight) || weight < 0.0) {
                weight = 0.0;
            } else if (weight > 1.0) {
                weight = 1.0;
            }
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
            if (residual < 0.0) {
                residual = 0.0;
            }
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

static int
xqc_conn_qoe_sched_find_stream(const xqc_conn_qoe_sched_t *sched,
                               uint64_t stream_id)
{
    if (!sched) {
        return -1;
    }

    uint32_t n = sched->n;
    if (n > XQC_QOE_MAX_STREAM) {
        n = XQC_QOE_MAX_STREAM;
    }

    for (uint32_t i = 0; i < n; ++i) {
        if (sched->stream_ids[i] == stream_id) {
            return (int)i;
        }
    }

    return -1;
}

static uint32_t
xqc_conn_qoe_drr_path_index(xqc_connection_t *conn,
                            const xqc_path_ctx_t *path)
{
    if (path && path->path_id < XQC_MAX_PATHS_COUNT) {
        return (uint32_t)path->path_id;
    }

    xqc_bool_t used[XQC_MAX_PATHS_COUNT] = {XQC_FALSE};
    if (conn) {
        xqc_list_head_t *pos, *next;
        xqc_path_ctx_t *candidate;
        xqc_list_for_each_safe(pos, next, &conn->conn_paths_list) {
            candidate = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
            if (candidate->path_id < XQC_MAX_PATHS_COUNT) {
                used[candidate->path_id] = XQC_TRUE;
            }
        }
    }

    for (uint32_t i = 0; i < XQC_MAX_PATHS_COUNT; ++i) {
        if (!used[i]) {
            return i;
        }
    }

    return 0;
}

static uint32_t
xqc_conn_qoe_drr_quantum(const xqc_connection_t *conn)
{
    uint32_t quantum = conn ? conn->conn_settings.max_pkt_out_size : 0;
    if (quantum == 0 && conn) {
        quantum = conn->pkt_out_size;
    }
    if (quantum == 0) {
        quantum = XQC_PACKET_OUT_SIZE;
    }

    return quantum;
}

static xqc_bool_t
xqc_conn_qoe_path_available(const xqc_path_ctx_t *path);

static double
xqc_conn_qoe_data_owd_us(const xqc_path_ctx_t *path);

static uint32_t
xqc_conn_qoe_collect_paths_by_owd(xqc_connection_t *conn,
                                  xqc_path_ctx_t **paths);

static void
xqc_conn_qoe_drr_sync(xqc_connection_t *conn)
{
    if (!conn) {
        return;
    }

    xqc_conn_qoe_sched_t old = conn->conn_qoe_sched;
    xqc_conn_qoe_sched_t next_sched;
    memset(&next_sched, 0, sizeof(next_sched));
    next_sched.allocation_version = conn->conn_qoe_state.allocation_version;
    next_sched.split_active = old.split_active;
    xqc_list_head_t *pos, *next;
    xqc_stream_t *stream;
    xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
        stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
        if (!xqc_conn_qoe_stream_available(stream)
            || !(stream->stream_weight > XQC_QOE_EPS))
        {
            continue;
        }
        if (next_sched.n >= XQC_QOE_MAX_STREAM) {
            continue;
        }

        uint32_t dst = next_sched.n++;
        next_sched.stream_ids[dst] = stream->stream_id;

        int old_idx = xqc_conn_qoe_sched_find_stream(&old,
                                                     stream->stream_id);
        if (old_idx >= 0) {
            for (uint32_t p = 0; p < XQC_MAX_PATHS_COUNT; ++p) {
                next_sched.deficit[p][dst] = old.deficit[p][old_idx];
                next_sched.path_debt[p][dst] = old.path_debt[p][old_idx];
            }
        }
    }

    conn->conn_qoe_sched = next_sched;
}

static double
xqc_conn_qoe_effective_stream_weight(xqc_stream_t *stream,
                                     const xqc_path_ctx_t *path)
{
    if (!stream) {
        return 0.0;
    }

    double w = stream->stream_weight;
    if (!(w > XQC_QOE_EPS)) {
        return 0.0;
    }

    if (path) {
        if (path->path_id >= XQC_MAX_PATHS_COUNT) {
            return 0.0;
        }

        double r = stream->stream_path_ratios[path->path_id];
        if (!(r > XQC_QOE_EPS)) {
            return 0.0;
        }
        w *= r;
    }

    return w > XQC_QOE_EPS ? w : 0.0;
}

static xqc_stream_t *
xqc_conn_qoe_drr_pick_stream(xqc_connection_t *conn,
                             xqc_path_ctx_t *path,
                             uint32_t path_idx,
                             uint32_t excluded_mask,
                             xqc_bool_t enforce_path_share,
                             xqc_bool_t replenish_deficit,
                             int *out_sched_idx)
{
    if (out_sched_idx) {
        *out_sched_idx = -1;
    }
    if (!conn) {
        return NULL;
    }

    xqc_conn_qoe_sched_t *sched = &conn->conn_qoe_sched;
    uint32_t n = sched->n;
    if (n > XQC_QOE_MAX_STREAM) {
        n = XQC_QOE_MAX_STREAM;
    }
    if (n == 0) {
        return NULL;
    }

    uint32_t quantum = xqc_conn_qoe_drr_quantum(conn);

    xqc_stream_t *best_stream = NULL;
    int best_idx = -1;
    int64_t best_deficit = INT64_MIN;
    double total_w = 0.0;
    xqc_stream_t *active_streams[XQC_QOE_MAX_STREAM];
    double active_weights[XQC_QOE_MAX_STREAM];
    uint32_t active_indices[XQC_QOE_MAX_STREAM];
    uint32_t active_n = 0;

    for (uint32_t i = 0; i < n; ++i) {
        if (excluded_mask & (1U << i)) {
            continue;
        }

        xqc_stream_t *stream =
            xqc_find_stream_by_id(sched->stream_ids[i], conn->streams_hash);
        if (!stream || xqc_get_stream_type(stream->stream_id)
            || stream->stream_sent_fin
            || xqc_list_empty(&stream->stream_send_queue))
        {
            continue;
        }

        double w = enforce_path_share
                   ? xqc_conn_qoe_effective_stream_weight(stream, path)
                   : stream->stream_weight;
        if (!(w > XQC_QOE_EPS)) {
            continue;
        }
        if (enforce_path_share && path
            && sched->path_debt[path_idx][i] > XQC_QOE_EPS)
        {
            continue;
        }

        active_streams[active_n] = stream;
        active_weights[active_n] = w;
        active_indices[active_n] = i;
        active_n++;
        total_w += w;
    }

    if (!(total_w > XQC_QOE_EPS)) {
        return NULL;
    }

    for (uint32_t a = 0; a < active_n; ++a) {
        uint32_t i = active_indices[a];
        xqc_stream_t *stream = active_streams[a];
        double w = active_weights[a];
        int64_t add = (int64_t)((double)quantum * (w / total_w) + 0.5);
        if (add <= 0) {
            add = 1;
        }

        if (replenish_deficit
            && sched->deficit[path_idx][i] <= INT64_MAX - add)
        {
            sched->deficit[path_idx][i] += add;
        }

        if (!best_stream || sched->deficit[path_idx][i] > best_deficit) {
            best_stream = stream;
            best_idx = (int)i;
            best_deficit = sched->deficit[path_idx][i];
        }
    }

    if (out_sched_idx) {
        *out_sched_idx = best_idx;
    }

    return best_stream;
}

static void
xqc_conn_qoe_record_path_bytes(xqc_connection_t *conn,
                               xqc_stream_t *stream,
                               uint32_t sched_idx,
                               uint32_t path_idx,
                               uint32_t bytes)
{
    if (!conn || !stream || bytes == 0
        || sched_idx >= XQC_QOE_MAX_STREAM
        || path_idx >= XQC_MAX_PATHS_COUNT)
    {
        return;
    }

    xqc_conn_qoe_sched_t *sched = &conn->conn_qoe_sched;
    for (uint32_t p = 0; p < XQC_MAX_PATHS_COUNT; ++p) {
        double ratio = stream->stream_path_ratios[p];
        if (ratio > XQC_QOE_EPS) {
            sched->path_debt[p][sched_idx] -= ratio * (double)bytes;
        }
    }
    sched->path_debt[path_idx][sched_idx] += (double)bytes;
}

static uint64_t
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

static int
xqc_conn_qoe_drr_schedule_packets(xqc_connection_t *conn,
                                  xqc_path_ctx_t *path,
                                  xqc_bool_t enforce_path_share,
                                  uint32_t packet_limit)
{
    if (!conn) {
        return 0;
    }

    int scheduled = 0;
    uint64_t scheduled_bytes_total = 0;
    uint32_t path_idx = xqc_conn_qoe_drr_path_index(conn, path);
    uint32_t quantum = xqc_conn_qoe_drr_quantum(conn);
    uint64_t remaining_bytes = UINT64_MAX;
    if (path) {
        remaining_bytes = xqc_conn_qoe_path_send_budget(path);
    }

    uint64_t qoe_budget = remaining_bytes == UINT64_MAX
                          ? UINT64_MAX
                          : remaining_bytes;
    if (qoe_budget == 0) {
        return 0;
    }

    for (;;) {
        if (qoe_budget != UINT64_MAX
            && scheduled_bytes_total >= qoe_budget)
        {
            break;
        }
        if (packet_limit > 0 && (uint32_t)scheduled >= packet_limit) {
            break;
        }

        uint32_t excluded_mask = 0;
        uint32_t scheduled_bytes = 0;
        int sched_idx = -1;
        int ret = 0;
        xqc_stream_t *stream = NULL;
        xqc_bool_t replenish_deficit = XQC_TRUE;

        for (;;) {
            stream = xqc_conn_qoe_drr_pick_stream(
                conn, path, path_idx, excluded_mask, enforce_path_share,
                replenish_deficit, &sched_idx);
            replenish_deficit = XQC_FALSE;
            if (!stream || sched_idx < 0) {
                break;
            }

            scheduled_bytes = 0;
            ret = xqc_conn_schedule_packets_limited(
                conn, &stream->stream_send_queue, XQC_TRUE,
                XQC_SEND_TYPE_NORMAL, path, 1, &scheduled_bytes);
            if (ret > 0) {
                break;
            }
            if (ret < 0) {
                return scheduled;
            }

            excluded_mask |= 1U << (uint32_t)sched_idx;
        }

        if (ret <= 0 || !stream || sched_idx < 0) {
            break;
        }

        if (scheduled_bytes == 0) {
            scheduled_bytes = quantum;
        }

        xqc_conn_qoe_log_scheduled_packets(conn, stream, path, ret,
                                           scheduled_bytes, "qoe");

        conn->conn_qoe_sched.deficit[path_idx][sched_idx] -=
            (int64_t)scheduled_bytes;
        if (path && conn->conn_qoe_sched.split_active) {
            xqc_conn_qoe_record_path_bytes(conn, stream, (uint32_t)sched_idx,
                                           path_idx, scheduled_bytes);
        }
        scheduled_bytes_total += scheduled_bytes;
        scheduled += ret;
    }

    return scheduled;
}

static void
xqc_conn_qoe_set_split_active(xqc_connection_t *conn, xqc_bool_t active)
{
    if (!conn) {
        return;
    }

    xqc_conn_qoe_sched_t *sched = &conn->conn_qoe_sched;
    if (sched->split_active == active) {
        return;
    }

    memset(sched->path_debt, 0, sizeof(sched->path_debt));
    sched->split_active = active;
}

static xqc_bool_t
xqc_conn_qoe_path_has_send_budget(const xqc_path_ctx_t *path)
{
    return xqc_conn_qoe_path_send_budget(path) > 0;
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
        if (!stream || xqc_get_stream_type(stream->stream_id)
            || stream->stream_sent_fin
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

static uint32_t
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
                   && xqc_conn_qoe_path_has_send_budget(path))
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
                    scheduled_bytes = xqc_conn_qoe_drr_quantum(conn);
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

static xqc_path_ctx_t *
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
        if (!(ratio > XQC_QOE_EPS)) {
            continue;
        }

        xqc_path_ctx_t *path = xqc_conn_qoe_find_path_by_id(conn, path_id);
        if (!xqc_conn_qoe_path_has_send_budget(path)) {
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

static uint32_t
xqc_conn_qoe_drain_old_backlog(xqc_connection_t *conn, uint32_t packet_budget,
                               xqc_bool_t strict_ds)
{
    if (!conn || packet_budget == 0) {
        return 0;
    }

    uint32_t scheduled = 0;
    xqc_bool_t progressed;

    do {
        progressed = XQC_FALSE;
        xqc_list_head_t *pos, *next;
        xqc_stream_t *stream;
        xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
            stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
            if (!stream || xqc_get_stream_type(stream->stream_id)
                || stream->stream_sent_fin
                || xqc_list_empty(&stream->stream_send_queue))
            {
                continue;
            }
            if (stream->qoe_video_index >= 0
                && !xqc_stream_qoe_video_is_head(stream))
            {
                continue;
            }

            xqc_path_ctx_t *fallback_path = NULL;
            if (strict_ds) {
                fallback_path =
                    xqc_conn_qoe_ratio_fallback_path(conn, stream);
                if (!fallback_path) {
                    continue;
                }
            }

            uint32_t remain = packet_budget - scheduled;
            if (remain == 0) {
                return scheduled;
            }

            int ret = xqc_conn_schedule_packets_limited(
                conn, &stream->stream_send_queue, XQC_TRUE,
                XQC_SEND_TYPE_NORMAL, fallback_path, 1, NULL);
            if (ret <= 0) {
                continue;
            }

            xqc_conn_qoe_log_scheduled_packets(conn, stream, fallback_path,
                                               ret, 0, "fallback");
            scheduled += (uint32_t)ret;
            progressed = XQC_TRUE;
            if (scheduled >= packet_budget) {
                return scheduled;
            }
        }
    } while (progressed);

    return scheduled;
}

static void
xqc_conn_qoe_clear_path_ratios(xqc_stream_t *stream)
{
    if (!stream) {
        return;
    }

    for (uint32_t i = 0; i < XQC_MAX_PATHS_COUNT; ++i) {
        stream->stream_path_ratios[i] = 0.0;
    }
}

static void
xqc_conn_qoe_clear_all_path_ratios(xqc_connection_t *conn)
{
    if (!conn) {
        return;
    }

    xqc_list_head_t *pos, *next;
    xqc_stream_t *stream;
    xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
        stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
        if (xqc_conn_qoe_stream_available(stream)) {
            xqc_conn_qoe_clear_path_ratios(stream);
        }
    }
}

static void
xqc_conn_qoe_set_single_path_ratios(xqc_connection_t *conn,
                                    const xqc_path_ctx_t *path)
{
    if (!conn || !path || path->path_id >= XQC_MAX_PATHS_COUNT) {
        return;
    }

    xqc_list_head_t *pos, *next;
    xqc_stream_t *stream;
    xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
        stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
        if (!xqc_conn_qoe_stream_available(stream)) {
            continue;
        }

        xqc_conn_qoe_clear_path_ratios(stream);
        stream->stream_path_ratios[path->path_id] = 1.0;
    }
}

static void
xqc_conn_qoe_set_two_path_ratio(xqc_stream_t *stream,
                                const xqc_path_ctx_t *path0,
                                const xqc_path_ctx_t *path1,
                                double bw0,
                                double bw1,
                                double alpha0)
{
    if (!stream || !path0 || !path1) {
        return;
    }

    double old_alpha0 = 0.0;
    double old_alpha1 = 0.0;
    if (path0->path_id < XQC_MAX_PATHS_COUNT) {
        old_alpha0 = stream->stream_path_ratios[path0->path_id];
    }
    if (path1->path_id < XQC_MAX_PATHS_COUNT) {
        old_alpha1 = stream->stream_path_ratios[path1->path_id];
    }

    xqc_conn_qoe_clear_path_ratios(stream);
    double raw_alpha0 = xqc_clamp(alpha0, 0.0, 1.0);
    alpha0 = raw_alpha0;

    if (path0->path_id < XQC_MAX_PATHS_COUNT) {
        stream->stream_path_ratios[path0->path_id] = alpha0;
    }
    if (path1->path_id < XQC_MAX_PATHS_COUNT) {
        stream->stream_path_ratios[path1->path_id] = 1.0 - alpha0;
    }

    xqc_connection_t *conn = stream->stream_conn;
    xqc_bool_t had_ratio = old_alpha0 > XQC_QOE_EPS
                           || old_alpha1 > XQC_QOE_EPS;
    if (XQC_QOE_SCHED_DEBUG_LOG
        && conn && conn->conn_type == XQC_CONN_TYPE_SERVER
        && (!had_ratio || fabs(old_alpha0 - alpha0) > XQC_QOE_EPS))
    {
        char ts[32];
        xqc_conn_qoe_sched_log_timestamp(ts, sizeof(ts));
        xqc_log(conn->log, XQC_LOG_REPORT,
               "|[%s SERVER QoE Alpha] version=%ui stream=%ui video=%d"
               " path0=%ui path1=%ui alpha0=%.3f->%.3f raw=%.3f"
               " bw0=%.3fMbps bw1=%.3fMbps weight=%.3f|",
               ts,
               conn->conn_qoe_state.allocation_version,
               stream->stream_id,
               stream->qoe_video_index,
               path0->path_id,
               path1->path_id,
               old_alpha0, alpha0, raw_alpha0,
               bw0 * 8.0 / 1000000.0,
               bw1 * 8.0 / 1000000.0,
               stream->stream_weight);
    }
}

static double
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

static double
xqc_conn_qoe_path_bw_bytesps(const xqc_path_ctx_t *path)
{
    if (!path || !path->path_send_ctl) {
        return 0.0;
    }

    xqc_send_ctl_t *ctl = path->path_send_ctl;
    uint64_t est_bw = xqc_send_ctl_get_est_bw(ctl);
    if (est_bw > 0) {
        return (double)est_bw;
    }

    if (!ctl->ctl_cong || !ctl->ctl_cong_callback
        || !ctl->ctl_cong_callback->xqc_cong_ctl_get_cwnd)
    {
        return 0.0;
    }

    uint64_t cwnd =
        ctl->ctl_cong_callback->xqc_cong_ctl_get_cwnd(ctl->ctl_cong);
    xqc_usec_t srtt = ctl->ctl_srtt;
    if (srtt == 0 && ctl->ctl_conn) {
        srtt = ctl->ctl_conn->conn_settings.initial_rtt;
    }

    return cwnd > 0 && srtt > 0
           ? (double)cwnd * 1000000.0 / (double)srtt
           : 0.0;
}

static xqc_bool_t
xqc_conn_qoe_stream_sendable(const xqc_stream_t *stream)
{
    return !xqc_get_stream_type(stream->stream_id)
           && !stream->stream_sent_fin
           && stream->stream_weight > XQC_QOE_EPS
           && !xqc_list_empty(&stream->stream_send_queue);
}

static void
xqc_conn_qoe_measure_stream_backlog(xqc_qoe_stream_item_t *item,
                                    double pkt_size)
{
    if (!item || !item->stream) {
        return;
    }

    item->remaining_bytes = 0.0;
    item->remaining_packets = 0;
    xqc_list_head_t *pos, *next;
    xqc_packet_out_t *packet_out;
    xqc_list_for_each_safe(pos, next, &item->stream->stream_send_queue) {
        packet_out = xqc_list_entry(pos, xqc_packet_out_t, po_list);
        item->remaining_bytes += packet_out->po_used_size;
        item->remaining_packets++;
    }

    if (!(item->remaining_bytes > 0.0) && item->remaining_packets > 0) {
        item->remaining_bytes = pkt_size * (double)item->remaining_packets;
    }
}

static size_t
xqc_conn_qoe_collect_sendable_streams(xqc_connection_t *conn,
                                      xqc_stream_t **streams)
{
    size_t n = 0;
    xqc_conn_qoe_sched_t *sched = &conn->conn_qoe_sched;
    uint32_t sched_n = sched->n > XQC_QOE_MAX_STREAM
                       ? XQC_QOE_MAX_STREAM : sched->n;
    for (uint32_t i = 0; i < sched_n; ++i) {
        xqc_stream_t *stream =
            xqc_find_stream_by_id(sched->stream_ids[i], conn->streams_hash);
        if (!xqc_conn_qoe_stream_sendable(stream)) {
            continue;
        }

        streams[n++] = stream;
    }

    return n;
}

static xqc_bool_t
xqc_conn_qoe_path_available(const xqc_path_ctx_t *path)
{
    return path
           && path->path_id < XQC_MAX_PATHS_COUNT
           && path->path_state == XQC_PATH_STATE_ACTIVE
           && path->app_path_status != XQC_APP_PATH_STATUS_FROZEN;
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

static void
xqc_conn_qoe_build_zero_sched_diag(xqc_connection_t *conn, char *buf,
                                   size_t len)
{
    if (!conn || !buf || len == 0) {
        return;
    }

    buf[0] = '\0';
    size_t off = 0;
    uint32_t quantum = xqc_conn_qoe_drr_quantum(conn);
    uint32_t qoe_backlog = 0;
    uint32_t fallback_backlog = 0;
    uint32_t paths_with_cwnd = 0;
    uint32_t paths_with_qoe_cwnd = 0;

    xqc_conn_qoe_sched_t *sched = &conn->conn_qoe_sched;
    uint32_t n = sched->n;
    if (n > XQC_QOE_MAX_STREAM) {
        n = XQC_QOE_MAX_STREAM;
    }

    for (uint32_t i = 0; i < n; ++i) {
        xqc_stream_t *stream =
            xqc_find_stream_by_id(sched->stream_ids[i], conn->streams_hash);
        if (!stream || xqc_get_stream_type(stream->stream_id)
            || stream->stream_sent_fin
            || !(stream->stream_weight > XQC_QOE_EPS)
            || xqc_list_empty(&stream->stream_send_queue))
        {
            continue;
        }
        qoe_backlog++;
    }

    xqc_list_head_t *pos, *next;
    xqc_stream_t *stream;
    xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
        stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
        if (!stream || xqc_get_stream_type(stream->stream_id)
            || stream->stream_sent_fin
            || xqc_list_empty(&stream->stream_send_queue))
        {
            continue;
        }
        if (stream->qoe_video_index >= 0
            && !xqc_stream_qoe_video_is_head(stream))
        {
            continue;
        }
        fallback_backlog++;
    }

    xqc_conn_qoe_diag_append(
        buf, len, &off, "mode=%s qoe_backlog=%u fallback_backlog=%u quantum=%u",
        conn->conn_settings.mp_scheduler_t ? "ds" : "ss",
        qoe_backlog, fallback_backlog, quantum);

    xqc_path_ctx_t *path;
    xqc_list_for_each_safe(pos, next, &conn->conn_paths_list) {
        path = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
        if (!xqc_conn_qoe_path_available(path) || !path->path_send_ctl) {
            continue;
        }

        xqc_send_ctl_t *ctl = path->path_send_ctl;
        uint64_t cwnd = 0;
        if (ctl->ctl_cong && ctl->ctl_cong_callback
            && ctl->ctl_cong_callback->xqc_cong_ctl_get_cwnd)
        {
            cwnd = ctl->ctl_cong_callback->xqc_cong_ctl_get_cwnd(
                ctl->ctl_cong);
        }
        uint64_t avail = xqc_conn_qoe_path_send_budget(path);
        uint32_t qoe_path_backlog = 0;

        for (uint32_t i = 0; i < n; ++i) {
            stream =
                xqc_find_stream_by_id(sched->stream_ids[i], conn->streams_hash);
            if (!stream || xqc_get_stream_type(stream->stream_id)
                || stream->stream_sent_fin
                || xqc_list_empty(&stream->stream_send_queue))
            {
                continue;
            }
            if (xqc_conn_qoe_effective_stream_weight(stream, path)
                > XQC_QOE_EPS)
            {
                qoe_path_backlog++;
            }
        }

        if (avail > 0) {
            paths_with_cwnd++;
            if (qoe_path_backlog > 0) {
                paths_with_qoe_cwnd++;
            }
        }

        xqc_conn_qoe_diag_append(
            buf, len, &off,
            " | p%llu avail=%llu cwnd=%llu inflight=%u sched=%u qoe_path=%u",
            (unsigned long long)path->path_id,
            (unsigned long long)avail,
            (unsigned long long)cwnd,
            ctl->ctl_bytes_in_flight,
            path->path_schedule_bytes,
            qoe_path_backlog);
    }

    const char *reason = "scheduler_rejected_or_pacing";
    if (qoe_backlog == 0 && fallback_backlog > 0) {
        reason = "no_positive_qoe_backlog";
    } else if (paths_with_cwnd == 0) {
        reason = "no_cwnd_budget";
    } else if (paths_with_qoe_cwnd == 0) {
        reason = "no_qoe_stream_on_path_with_cwnd";
    }

    xqc_conn_qoe_diag_append(buf, len, &off, " reason=%s", reason);
}

static void
xqc_conn_qoe_count_positive_streams(xqc_connection_t *conn,
                                    uint32_t *positive_count,
                                    uint32_t *sendable_count)
{
    if (positive_count) {
        *positive_count = 0;
    }
    if (sendable_count) {
        *sendable_count = 0;
    }
    if (!conn) {
        return;
    }

    xqc_conn_qoe_sched_t *sched = &conn->conn_qoe_sched;
    uint32_t n = sched->n;
    if (n > XQC_QOE_MAX_STREAM) {
        n = XQC_QOE_MAX_STREAM;
    }

    for (uint32_t i = 0; i < n; ++i) {
        xqc_stream_t *stream =
            xqc_find_stream_by_id(sched->stream_ids[i], conn->streams_hash);
        if (!stream || xqc_get_stream_type(stream->stream_id)
            || stream->stream_sent_fin
            || !(stream->stream_weight > XQC_QOE_EPS))
        {
            continue;
        }

        if (positive_count) {
            (*positive_count)++;
        }
        if (sendable_count && !xqc_list_empty(&stream->stream_send_queue)) {
            (*sendable_count)++;
        }
    }
}

static int
xqc_conn_qoe_drr_schedule_paths_by_owd(xqc_connection_t *conn)
{
    if (!conn) {
        return 0;
    }

    xqc_path_ctx_t *paths[XQC_MAX_PATHS_COUNT];
    uint32_t count = xqc_conn_qoe_collect_paths_by_owd(conn, paths);

    int scheduled = 0;
    for (;;) {
        xqc_bool_t progressed = XQC_FALSE;
        for (uint32_t i = 0; i < count; ++i) {
            int ret = xqc_conn_qoe_drr_schedule_packets(
                conn, paths[i], XQC_TRUE, 0);
            if (ret > 0) {
                scheduled += ret;
                progressed = XQC_TRUE;
            }
        }

        if (progressed) {
            continue;
        }

        /* If the target path cannot make progress, borrow one packet on an
         * available path and account it as debt before retrying strict shares. */
        for (uint32_t i = 0; i < count; ++i) {
            int ret = xqc_conn_qoe_drr_schedule_packets(
                conn, paths[i], XQC_FALSE, 1);
            if (ret > 0) {
                scheduled += ret;
                progressed = XQC_TRUE;
                break;
            }
        }

        if (!progressed) {
            break;
        }
    }

    return scheduled;
}

static int
xqc_conn_compute_stream_path_ratios(xqc_connection_t *conn,
                                    xqc_bool_t *has_two_paths)
{
    if (has_two_paths) {
        *has_two_paths = XQC_FALSE;
    }

    xqc_list_head_t *pos, *next;
    xqc_stream_t *stream;

    xqc_path_ctx_t *path0 = NULL, *path1 = NULL;

    xqc_list_for_each_safe(pos, next, &conn->conn_paths_list) {
        xqc_path_ctx_t *p = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
        if (!xqc_conn_qoe_path_available(p)) {
            continue;
        }
        if (p->path_id == 0) {
            path0 = p;
        } else if (p->path_id == 1) {
            path1 = p;
        }
    }

    if (path0 == NULL && path1 == NULL) {
        xqc_conn_qoe_clear_all_path_ratios(conn);
        return -1;
    }

    if (path0 == NULL || path1 == NULL) {
        xqc_conn_qoe_set_single_path_ratios(conn, path0 ? path0 : path1);
        return 0;
    }
    if (has_two_paths) {
        *has_two_paths = XQC_TRUE;
    }

    double d0 = xqc_conn_qoe_data_owd_us(path0);
    double d1 = xqc_conn_qoe_data_owd_us(path1);
    xqc_bool_t path0_is_fast = d0 <= d1;
    double d_fast = d0 <= d1 ? d0 : d1;
    double d_slow = d0 <= d1 ? d1 : d0;

    xqc_stream_t *sendable_streams[XQC_QOE_MAX_STREAM];
    size_t n = xqc_conn_qoe_collect_sendable_streams(conn, sendable_streams);
    if (n == 0) {
        xqc_conn_qoe_clear_all_path_ratios(conn);
        return 0;
    }

    xqc_list_for_each_safe(pos, next, &conn->conn_all_streams) {
        stream = xqc_list_entry(pos, xqc_stream_t, all_stream_list);
        if (!xqc_conn_qoe_stream_available(stream)) {
            continue;
        }

        xqc_bool_t is_sendable = XQC_FALSE;
        for (size_t i = 0; i < n; ++i) {
            if (sendable_streams[i] == stream) {
                is_sendable = XQC_TRUE;
                break;
            }
        }
        if (!is_sendable) {
            xqc_conn_qoe_clear_path_ratios(stream);
        }
    }

    double bw0 = xqc_conn_qoe_path_bw_bytesps(path0);
    double bw1 = xqc_conn_qoe_path_bw_bytesps(path1);
    if (!(bw0 > 0.0) && !(bw1 > 0.0)) {
        bw0 = 1.0;
        bw1 = 1.0;
    } else if (!(bw0 > 0.0)) {
        bw0 = bw1;
    } else if (!(bw1 > 0.0)) {
        bw1 = bw0;
    }

    uint64_t ratio_path_id = path0->path_id;
    uint64_t other_path_id = path1->path_id;
    double rho0 = bw0 / (bw0 + bw1);
    rho0 = xqc_clamp(rho0, 0.0, 1.0);

    if (n == 1) {
        xqc_conn_qoe_set_two_path_ratio(sendable_streams[0], path0, path1,
                                        bw0, bw1, rho0);
        return 0;
    }

    double B_total_bytesps = bw0 + bw1;
    double delta_d = (d_slow - d_fast) / 1000000.0;
    if (!(delta_d > 0.0)) delta_d = 0.0;

    double pkt_size = (double)conn->conn_settings.max_pkt_out_size;
    if (!(pkt_size > 0.0)) {
        pkt_size = (double)conn->pkt_out_size;
    }
    if (!(pkt_size > 0.0)) {
        pkt_size = (double)XQC_PACKET_OUT_SIZE;
    }

    xqc_qoe_stream_item_t items[XQC_QOE_MAX_STREAM];
    double best_alpha[XQC_QOE_MAX_STREAM];
    double cand_alpha[XQC_QOE_MAX_STREAM];
    double old_alpha[XQC_QOE_MAX_STREAM];
    uint64_t old_choice[XQC_QOE_MAX_STREAM];
    memset(items, 0, sizeof(items));

    double sum_w_raw = 0.0;
    for (size_t i = 0; i < n; ++i) {
        stream = sendable_streams[i];
        items[i].stream = stream;
        items[i].w = stream->stream_weight;
        xqc_conn_qoe_measure_stream_backlog(&items[i], pkt_size);
        sum_w_raw += items[i].w;
    }

    double horizon_bytes = 0.0;
    for (size_t i = 0; i < n; i++) {
        items[i].w /= sum_w_raw;
        horizon_bytes += items[i].remaining_bytes;
    }
    if (!(horizon_bytes > 0.0)) {
        horizon_bytes = pkt_size;
    }

    for (size_t i = 0; i < n; i++) {
        old_choice[i] = xqc_qoe_stream_choice_by_path_id(items[i].stream);
    }

    double best_cost = XQC_QOE_MAX;
    double best_delta = XQC_QOE_MAX;
    xqc_bool_t found = XQC_FALSE;
    for (size_t split_j = 0; split_j < n; ++split_j) {
        double wj = items[split_j].w;
        if (!(wj > XQC_QOE_EPS)) {
            continue;
        }

        uint64_t subset_count = (uint64_t)1 << (n - 1);
        for (uint64_t mask = 0; mask < subset_count; ++mask) {
            double sum_path0 = 0.0;
            size_t bit = 0;
            for (size_t i = 0; i < n; ++i) {
                cand_alpha[i] = 0.0;
                if (i == split_j) {
                    continue;
                }
                if (mask & ((uint64_t)1 << bit)) {
                    cand_alpha[i] = 1.0;
                    sum_path0 += items[i].w;
                }
                bit++;
            }

            double leftover = rho0 - sum_path0;
            if (leftover < -1e-10 || leftover > wj + 1e-10) {
                continue;
            }
            cand_alpha[split_j] = xqc_clamp(leftover / wj, 0.0, 1.0);

            double cost = xqc_qoe_candidate_erb_cost(
                items, n, cand_alpha, B_total_bytesps, delta_d, pkt_size,
                path0_is_fast);
            double delta = xqc_qoe_candidate_delta(
                items, n, cand_alpha, old_choice,
                ratio_path_id, other_path_id);

            if (!found
                || cost < best_cost - XQC_QOE_ERB_TIE_EPS
                || (fabs(cost - best_cost) <= XQC_QOE_ERB_TIE_EPS
                        && delta < best_delta))
            {
                memcpy(best_alpha, cand_alpha, n * sizeof(double));
                best_cost = cost;
                best_delta = delta;
                found = XQC_TRUE;
            }
        }
    }

    uint64_t whole_subset_count = (uint64_t)1 << n;
    for (uint64_t mask = 0; mask < whole_subset_count; ++mask) {
        if (!xqc_qoe_build_whole_candidate(
                items, n, mask, rho0, horizon_bytes, pkt_size, cand_alpha))
        {
            continue;
        }

        double cost = xqc_qoe_candidate_erb_cost(
            items, n, cand_alpha, B_total_bytesps, delta_d, pkt_size,
            path0_is_fast);
        double delta = xqc_qoe_candidate_delta(
            items, n, cand_alpha, old_choice,
            ratio_path_id, other_path_id);

        if (!found
            || cost < best_cost - XQC_QOE_ERB_TIE_EPS
            || (fabs(cost - best_cost) <= XQC_QOE_ERB_TIE_EPS
                    && delta < best_delta))
        {
            memcpy(best_alpha, cand_alpha, n * sizeof(double));
            best_cost = cost;
            best_delta = delta;
            found = XQC_TRUE;
        }
    }

    if (!found) {
        for (size_t i = 0; i < n; i++) {
            best_alpha[i] = rho0;
        }
    } else if (xqc_qoe_build_old_choice_alpha(items, n, old_choice, rho0,
                                              ratio_path_id,
                                              other_path_id,
                                              B_total_bytesps, delta_d,
                                              pkt_size, path0_is_fast,
                                              old_alpha))
    {
        double old_cost = xqc_qoe_candidate_erb_cost(
            items, n, old_alpha, B_total_bytesps, delta_d, pkt_size,
            path0_is_fast);
        if (!(best_cost < old_cost
                          * (1.0 - XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO)))
        {
            memcpy(best_alpha, old_alpha, n * sizeof(double));
        }
    }

    for (size_t i = 0; i < n; i++) {
        xqc_conn_qoe_set_two_path_ratio(items[i].stream, path0, path1,
                                        bw0, bw1, best_alpha[i]);
    }

    return 0;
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
    xqc_bool_t strict_ds = XQC_FALSE;
    int qoe_scheduled = 0;
    if (has_qoe) {
        xqc_conn_qoe_drr_sync(conn);
    }

    uint32_t positive_streams = 0;
    uint32_t sendable_streams = 0;

    xqc_conn_qoe_count_positive_streams(conn, &positive_streams,
                                    &sendable_streams);

    if (has_qoe && conn->conn_type == XQC_CONN_TYPE_SERVER
        && conn->conn_settings.mp_scheduler_t
        && positive_streams > 1 && sendable_streams > 1)
    {
        xqc_bool_t has_two_paths = XQC_FALSE;
        int ratio_ret = xqc_conn_compute_stream_path_ratios(
            conn, &has_two_paths);
        if (ratio_ret == 0) {
            strict_ds = XQC_TRUE;
            xqc_conn_qoe_set_split_active(conn, has_two_paths);
            qoe_scheduled = xqc_conn_qoe_drr_schedule_paths_by_owd(conn);
        } else {
            xqc_conn_qoe_set_split_active(conn, XQC_FALSE);
            xqc_conn_qoe_clear_all_path_ratios(conn);
            qoe_scheduled = xqc_conn_qoe_drr_schedule_packets(
                conn, NULL, XQC_FALSE, 0);
        }
    } else {
        xqc_conn_qoe_set_split_active(conn, XQC_FALSE);
        xqc_conn_qoe_clear_all_path_ratios(conn);
        qoe_scheduled = xqc_conn_qoe_drr_schedule_packets(
            conn, NULL, XQC_FALSE, 0);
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
            conn, UINT32_MAX, strict_ds);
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
