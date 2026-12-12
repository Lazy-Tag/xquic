/**
 * @copyright Copyright (c) 2022, Alibaba Group Holding Limited
 */

#include "xqc_weight_stream_internal.h"

/* DS two-path ERB allocation and optional send-history boundary. */
#define XQC_QOE_CHOICE_SPLIT UINT64_MAX
#define XQC_QOE_CHOICE_UNKNOWN (UINT64_MAX - 1)

typedef struct xqc_qoe_stream_item_s {
    xqc_stream_t *stream;
    double        w;      /* normalized weight, sum=1 */
    double        remaining_bytes;
    uint64_t      remaining_packets;
    uint64_t      next_offset;
    /* Predicted blocking of future fast-path data by earlier slow-path data. */
    double        history_block_seconds;
} xqc_qoe_stream_item_t;

static double
xqc_qoe_split_erb_cost(double wj, double alpha,
                       double B_total_bytesps, double delta_d,
                       double pkt_size, uint64_t remaining_packets,
                       double history_block_seconds)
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

    if (alpha <= XQC_QOE_EPS) {
        return 0.0;
    }

    uint64_t history_packets = 0;
    if (history_block_seconds > 0.0) {
        double history_window = xqc_min(history_block_seconds, delta_d);
        history_packets = (uint64_t)(wj * B_total_bytesps
                                    * history_window / pkt_size);
        history_packets = xqc_min(history_packets, mj);
    }
    if ((1.0 - alpha) <= XQC_QOE_EPS) {
        return (double)history_packets;
    }

    double denom = 1.0 - alpha;
    double one_minus_a_pow_m = -expm1((double)mj * log(alpha));
    double cost = (double)mj * alpha
                  - (alpha * one_minus_a_pow_m / denom);

    /* Empty-history ERB for slot k is alpha - alpha^k. An earlier slow
     * packet makes it alpha while pending: add sum_{k=1..h} alpha^k. */
    if (history_packets > 0) {
        cost += alpha * -expm1((double)history_packets * log(alpha)) / denom;
    }

    return cost >= 0.0 ? cost : 0.0;
}

static double
xqc_qoe_candidate_erb_cost(const xqc_qoe_stream_item_t *items, size_t n,
                           const double *alpha,
                           double B_total_bytesps, double delta_d,
                           double pkt_size, xqc_bool_t alpha0_is_fast,
                           size_t current_idx, double *other_cost)
{
    if (other_cost) {
        *other_cost = 0.0;
    }
    if (!items || !alpha || n == 0) {
        return XQC_QOE_MAX;
    }

    double cost = 0.0;
    for (size_t i = 0; i < n; ++i) {
        double alpha_fast = alpha0_is_fast ? alpha[i] : 1.0 - alpha[i];
        double stream_cost = xqc_qoe_split_erb_cost(items[i].w, alpha_fast,
                                       B_total_bytesps, delta_d,
                                       pkt_size,
                                       items[i].remaining_packets,
                                       items[i].history_block_seconds);
        /* Other videos participate in capacity balance and break ties in
         * current-video ERB. Legacy callers without video metadata retain
         * the original aggregate objective. */
        if (current_idx < n && i != current_idx) {
            if (other_cost) {
                *other_cost += stream_cost;
            }
        } else {
            cost += stream_cost;
        }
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
xqc_qoe_candidate_better(xqc_bool_t found, double cost, double other_cost,
                         double delta, double best_cost,
                         double best_other_cost, double best_delta)
{
    if (!found) {
        return XQC_TRUE;
    }
    if (cost < best_cost - XQC_QOE_ERB_TIE_EPS) {
        return XQC_TRUE;
    }
    if (fabs(cost - best_cost) <= XQC_QOE_ERB_TIE_EPS) {
        if (other_cost < best_other_cost - XQC_QOE_ERB_TIE_EPS) {
            return XQC_TRUE;
        }
        return fabs(other_cost - best_other_cost) <= XQC_QOE_ERB_TIE_EPS
               && delta < best_delta;
    }
    return XQC_FALSE;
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
xqc_qoe_build_sticky_candidate(const xqc_qoe_stream_item_t *items, size_t n,
                               const uint64_t *old_choice,
                               uint64_t path0_id, uint64_t path1_id,
                               double rho0, double horizon_bytes,
                               double pkt_size, double *alpha)
{
    size_t split_idx = n;
    double whole_share = 0.0;
    for (size_t i = 0; i < n; ++i) {
        if (old_choice[i] == path0_id) {
            alpha[i] = 1.0;
            whole_share += items[i].w;
        } else if (old_choice[i] == path1_id) {
            alpha[i] = 0.0;
        } else if (old_choice[i] == XQC_QOE_CHOICE_SPLIT && split_idx == n) {
            split_idx = i;
        } else {
            /* A new stream or multiple old splits have no feasible sticky
             * assignment under the current two-path model. */
            return XQC_FALSE;
        }
    }
    if (split_idx == n) {
        return fabs(whole_share - rho0) * horizon_bytes
               <= pkt_size + XQC_QOE_ERB_TIE_EPS;
    }
    double leftover = rho0 - whole_share;
    double w = items[split_idx].w;
    if (!(w > XQC_QOE_EPS) || leftover < -1e-10 || leftover > w + 1e-10) {
        return XQC_FALSE;
    }
    /* Retain path ownership and the split identity, adjusting only its
     * fraction as required by the latest capacity ratio and weights. */
    alpha[split_idx] = xqc_clamp(leftover / w, 0.0, 1.0);
    return XQC_TRUE;
}

static xqc_bool_t
xqc_qoe_erb_allows_switch(double cost, double other_cost,
                          double old_cost, double old_other_cost)
{
    if (cost < old_cost - XQC_QOE_ERB_TIE_EPS) {
        return cost <= old_cost * (1.0 - XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO)
                       + XQC_QOE_ERB_TIE_EPS;
    }
    if (fabs(cost - old_cost) <= XQC_QOE_ERB_TIE_EPS) {
        return other_cost < old_other_cost - XQC_QOE_ERB_TIE_EPS
               && other_cost <= old_other_cost
                    * (1.0 - XQC_QOE_OLD_CHOICE_ERB_IMPROVE_RATIO)
                    + XQC_QOE_ERB_TIE_EPS;
    }
    return XQC_FALSE;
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
    alpha0 = xqc_clamp(alpha0, 0.0, 1.0);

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
               old_alpha0, alpha0, alpha0,
               bw0 * 8.0 / 1000000.0,
               bw1 * 8.0 / 1000000.0,
               stream->stream_weight);
    }
}

double
xqc_conn_qoe_path_bw_bytesps(const xqc_path_ctx_t *path)
{
    if (!path || !path->path_send_ctl) {
        return 0.0;
    }

    xqc_send_ctl_t *ctl = path->path_send_ctl;
#if XQC_QOE_DS_USE_SEND_RATE_SAMPLE
    if (ctl->ctl_conn && ctl->ctl_conn->conn_type == XQC_CONN_TYPE_SERVER
        && path->path_send_bandwidth_valid && path->path_send_bandwidth > 0)
    {
        return (double)path->path_send_bandwidth / 8.0;
    }
#endif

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

static void
xqc_conn_qoe_measure_stream_backlog(xqc_qoe_stream_item_t *item,
                                    double pkt_size)
{
    if (!item || !item->stream) {
        return;
    }

    item->remaining_bytes = 0.0;
    item->remaining_packets = 0;
    item->next_offset = UINT64_MAX;
    xqc_list_head_t *pos, *next;
    xqc_packet_out_t *packet_out;
    xqc_list_for_each_safe(pos, next, &item->stream->stream_send_queue) {
        packet_out = xqc_list_entry(pos, xqc_packet_out_t, po_list);
        item->remaining_bytes += packet_out->po_used_size;
        item->remaining_packets++;
        for (unsigned i = 0; i < XQC_MAX_STREAM_FRAME_IN_PO; ++i) {
            const xqc_po_stream_frame_t *frame = &packet_out->po_stream_frames[i];
            if (frame->ps_is_used && !frame->ps_is_reset && frame->ps_length > 0
                && frame->ps_stream_id == item->stream->stream_id)
            {
                item->next_offset = xqc_min(item->next_offset, frame->ps_offset);
            }
        }
    }

    if (!(item->remaining_bytes > 0.0) && item->remaining_packets > 0) {
        item->remaining_bytes = pkt_size * (double)item->remaining_packets;
    }
}

static void
xqc_qoe_measure_history_packet(xqc_qoe_stream_item_t *items, size_t n,
                               const xqc_packet_out_t *packet,
                               double block_seconds)
{
    /* Preserve the original-send model; do not turn loss recovery into
     * permanent path affinity or count retransmissions as new data. */
    if (!(block_seconds > 0.0) || packet->po_acked || packet->po_origin
        || (packet->po_flag & (XQC_POF_RETRANSED | XQC_POF_REINJECTED_REPLICA))
        || !(packet->po_frame_types & XQC_FRAME_BIT_STREAM))
    {
        return;
    }
    for (unsigned f = 0; f < XQC_MAX_STREAM_FRAME_IN_PO; ++f) {
        const xqc_po_stream_frame_t *frame = &packet->po_stream_frames[f];
        if (!frame->ps_is_used || frame->ps_is_reset || frame->ps_length == 0) {
            continue;
        }
        for (size_t i = 0; i < n; ++i) {
            if (frame->ps_stream_id == items[i].stream->stream_id
                && items[i].next_offset != UINT64_MAX
                && frame->ps_offset < items[i].next_offset
                && frame->ps_length <= items[i].next_offset - frame->ps_offset)
            {
                items[i].history_block_seconds = xqc_max(
                    items[i].history_block_seconds, block_seconds);
            }
        }
    }
}

static void
xqc_conn_qoe_measure_send_history(xqc_connection_t *conn,
                                  xqc_qoe_stream_item_t *items, size_t n,
                                  const xqc_path_ctx_t *slow_path,
                                  double fast_owd_us, double slow_owd_us,
                                  xqc_usec_t now)
{
    for (size_t i = 0; i < n; ++i) {
        items[i].history_block_seconds = 0.0;
    }
    if (!(slow_owd_us > fast_owd_us)) {
        return;
    }
    double gap_us = slow_owd_us - fast_owd_us;
    xqc_list_head_t *pos;
    if (conn->conn_send_queue) {
        xqc_list_for_each(pos,
            &conn->conn_send_queue->sndq_unacked_packets[XQC_PNS_APP_DATA])
        {
            const xqc_packet_out_t *packet =
                xqc_list_entry(pos, xqc_packet_out_t, po_list);
            if (packet->po_path_id != slow_path->path_id
                || packet->po_sent_time == 0 || packet->po_sent_time > now)
            {
                continue;
            }
            double age_us = (double)(now - packet->po_sent_time);
            xqc_qoe_measure_history_packet(items, n, packet,
                                            (gap_us - age_us) / 1000000.0);
        }
    }
    /* Already assigned but unsent data has age zero in the OWD-only model. */
    xqc_list_for_each(pos, &slow_path->path_schedule_buf[XQC_SEND_TYPE_NORMAL]) {
        const xqc_packet_out_t *packet =
            xqc_list_entry(pos, xqc_packet_out_t, po_list);
        xqc_qoe_measure_history_packet(items, n, packet, gap_us / 1000000.0);
    }
}

int
xqc_ds_compute_path_ratios(xqc_connection_t *conn)
{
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

    double pkt_size = (double)xqc_qoe_packet_quantum(conn);

    xqc_qoe_stream_item_t items[XQC_QOE_MAX_STREAM];
    double best_alpha[XQC_QOE_MAX_STREAM];
    double cand_alpha[XQC_QOE_MAX_STREAM];
    double sticky_alpha[XQC_QOE_MAX_STREAM];
    uint64_t old_choice[XQC_QOE_MAX_STREAM];
    memset(items, 0, sizeof(items));

    double sum_w_raw = 0.0;
    size_t current_idx = n;
    for (size_t i = 0; i < n; ++i) {
        stream = sendable_streams[i];
        items[i].stream = stream;
        items[i].w = stream->stream_weight;
        if (stream->qoe_video_index >= 0
            && (current_idx == n || stream->qoe_video_index
                < items[current_idx].stream->qoe_video_index))
        {
            current_idx = i;
        }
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

    /* Disabled by default: zero-initialized items retain the future-only ERB.
     * When enabled, share one snapshot across both objective dimensions and
     * the old candidate used for the switching gate. */
    if (XQC_QOE_DS_USE_SEND_HISTORY) {
        xqc_conn_qoe_measure_send_history(conn, items, n,
            path0_is_fast ? path1 : path0, d_fast, d_slow,
            xqc_monotonic_timestamp());
    }

    for (size_t i = 0; i < n; i++) {
        old_choice[i] = xqc_qoe_stream_choice_by_path_id(items[i].stream);
    }

    double best_cost = XQC_QOE_MAX;
    double best_delta = XQC_QOE_MAX;
    double best_other_cost = XQC_QOE_MAX;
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

            double other_cost;
            double cost = xqc_qoe_candidate_erb_cost(
                items, n, cand_alpha, B_total_bytesps, delta_d, pkt_size,
                path0_is_fast, current_idx, &other_cost);
            double delta = xqc_qoe_candidate_delta(
                items, n, cand_alpha, old_choice,
                ratio_path_id, other_path_id);

            if (xqc_qoe_candidate_better(found, cost, other_cost, delta,
                                         best_cost, best_other_cost, best_delta))
            {
                memcpy(best_alpha, cand_alpha, n * sizeof(double));
                best_cost = cost;
                best_delta = delta;
                best_other_cost = other_cost;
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

        double other_cost;
        double cost = xqc_qoe_candidate_erb_cost(
            items, n, cand_alpha, B_total_bytesps, delta_d, pkt_size,
            path0_is_fast, current_idx, &other_cost);
        double delta = xqc_qoe_candidate_delta(
            items, n, cand_alpha, old_choice,
            ratio_path_id, other_path_id);

        if (xqc_qoe_candidate_better(found, cost, other_cost, delta,
                                     best_cost, best_other_cost, best_delta))
        {
            memcpy(best_alpha, cand_alpha, n * sizeof(double));
            best_cost = cost;
            best_delta = delta;
            best_other_cost = other_cost;
            found = XQC_TRUE;
        }
    }

    if (!found) {
        for (size_t i = 0; i < n; i++) {
            best_alpha[i] = rho0;
        }
    } else if (xqc_qoe_build_sticky_candidate(items, n, old_choice,
                    ratio_path_id, other_path_id, rho0, horizon_bytes,
                    pkt_size, sticky_alpha))
    {
        double old_other_cost;
        double old_cost = xqc_qoe_candidate_erb_cost(
            items, n, sticky_alpha, B_total_bytesps, delta_d, pkt_size,
            path0_is_fast, current_idx, &old_other_cost);
        if (!xqc_qoe_erb_allows_switch(best_cost, best_other_cost,
                                       old_cost, old_other_cost))
        {
            memcpy(best_alpha, sticky_alpha, n * sizeof(double));
        }
    }

    for (size_t i = 0; i < n; i++) {
        xqc_conn_qoe_set_two_path_ratio(items[i].stream, path0, path1,
                                        bw0, bw1, best_alpha[i]);
    }

    return 0;
}
