#include "src/transport/scheduler/xqc_scheduler_ack_v1.h"

#include "src/common/xqc_algorithm.h"
#include "src/transport/scheduler/xqc_scheduler_common.h"
#include "src/transport/xqc_conn.h"
#include "src/transport/xqc_send_ctl.h"

#define XQC_ACK_V1_DOUBLE_EPS 1e-6
#define XQC_ACK_V1_MIN_ACTIVE_WINDOW_US (50 * 1000)
#define XQC_ACK_V1_MIN_MEASUREMENT_FRESHNESS_US (100 * 1000)

static xqc_bool_t
xqc_ack_v1_cross_path_is_active(xqc_path_ctx_t *path, xqc_usec_t now)
{
    xqc_send_ctl_t *send_ctl = path ? path->path_send_ctl : NULL;
    if (!send_ctl || send_ctl->ctl_srtt == 0
        || send_ctl->ctl_srtt == XQC_MAX_UINT64_VALUE)
    {
        return XQC_FALSE;
    }

    xqc_usec_t last_recv_time = path->path_last_recv_time;
    if (last_recv_time == 0 || now < last_recv_time) {
        return XQC_FALSE;
    }

    xqc_usec_t active_window = send_ctl->ctl_srtt;
    active_window = xqc_max(XQC_ACK_V1_MIN_ACTIVE_WINDOW_US, active_window);
    return now - last_recv_time <= active_window;
}

static xqc_bool_t
xqc_ack_v1_measurement_is_fresh(xqc_send_ctl_t *send_ctl, xqc_usec_t now)
{
    if (!send_ctl || now == 0) {
        return XQC_FALSE;
    }

    xqc_ack_path_measurement_t *measurement =
        &send_ctl->ctl_ack_path_measurement;
    if (measurement->sample_count == 0 || measurement->srtt == 0
        || measurement->update_time == 0 || now < measurement->update_time)
    {
        return XQC_FALSE;
    }

    xqc_usec_t freshness = measurement->srtt > XQC_MAX_UINT64_VALUE / 3
        ? XQC_MAX_UINT64_VALUE : measurement->srtt * 3;
    freshness = xqc_max(XQC_ACK_V1_MIN_MEASUREMENT_FRESHNESS_US, freshness);
    return now - measurement->update_time <= freshness;
}

static xqc_bool_t
xqc_ack_v1_get_measured_ack_owd(xqc_send_ctl_t *send_ctl,
    xqc_owd_t *ack_owd)
{
    if (!send_ctl || !ack_owd) {
        return XQC_FALSE;
    }

    xqc_ack_path_measurement_t *measurement =
        &send_ctl->ctl_ack_path_measurement;
    if (measurement->sample_count == 0 || measurement->srtt == 0) {
        return XQC_FALSE;
    }

    xqc_owd_t data_owd = measurement->smoothed_data_owd
        - measurement->clock_offset;
    if (data_owd <= 0 || data_owd >= (xqc_owd_t)measurement->srtt) {
        return XQC_FALSE;
    }

    *ack_owd = (xqc_owd_t)measurement->srtt - data_owd;
    return XQC_TRUE;
}

xqc_bool_t
xqc_ack_v1_get_candidate_ack_owd(xqc_send_ctl_t *send_ctl,
    xqc_usec_t now, xqc_bool_t is_origin_path, xqc_owd_t *ack_owd)
{
    if (!xqc_ack_v1_get_measured_ack_owd(send_ctl, ack_owd)) {
        return XQC_FALSE;
    }

    return is_origin_path
        || xqc_ack_v1_measurement_is_fresh(send_ctl, now);
}

xqc_bool_t
xqc_ack_v1_get_ack_owd_at(xqc_send_ctl_t *send_ctl, xqc_usec_t now,
    xqc_owd_t *ack_owd)
{
    return xqc_ack_v1_get_candidate_ack_owd(
        send_ctl, now, XQC_FALSE, ack_owd);
}

xqc_bool_t
xqc_ack_v1_get_ack_owd(xqc_send_ctl_t *send_ctl, xqc_owd_t *ack_owd)
{
    return xqc_ack_v1_get_ack_owd_at(
        send_ctl, xqc_monotonic_timestamp(), ack_owd);
}

#ifdef XQC_DEBUG
static void
xqc_ack_v1_log_skip(xqc_connection_t *conn, xqc_packet_out_t *packet_out,
    xqc_path_ctx_t *path, uint64_t origin_path_id, xqc_usec_t now,
    const char *reason)
{
    xqc_ack_path_measurement_t *measurement =
        &path->path_send_ctl->ctl_ack_path_measurement;
    xqc_usec_t age = measurement->update_time > 0
        && now >= measurement->update_time
        ? now - measurement->update_time : XQC_MAX_UINT64_VALUE;
    xqc_log(conn->log, XQC_LOG_REPORT,
        "|ACK_SCHED_SKIP|largest_ack:%ui|origin:%ui|candidate:%ui|"
        "reason:%s|state:%d|app_status:%d|samples:%ud|"
        "measurement_age_us:%ui|",
        packet_out->po_largest_ack, origin_path_id, path->path_id,
        reason, path->path_state, path->app_path_status,
        measurement->sample_count, age);
}
#endif

static double
xqc_ack_v1_get_path_score(xqc_connection_t *conn, xqc_path_ctx_t *path,
    xqc_owd_t ack_owd, xqc_owd_t max_ack_owd, uint64_t original_path_id)
{
    double k = conn->conn_settings.mp_ack_scheduler_params.k;
    double score;
    xqc_bool_t is_origin_path = original_path_id == path->path_id;

    score = (k * is_origin_path * (path->path_skip_sent_ack + 1)
        + (1 - k) * (double) max_ack_owd
            / ((double) ack_owd + XQC_ACK_V1_DOUBLE_EPS));

    if (score < 1e-6 && is_origin_path) {
        score = 1;
    }

    return score;
}

xqc_path_ctx_t *
xqc_scheduler_get_ack_path_v1(void *scheduler,
    xqc_connection_t *conn, xqc_packet_out_t *packet_out, int check_cwnd,
    int reinject, xqc_bool_t *cc_blocked)
{
    xqc_list_head_t *pos, *next;
    xqc_path_ctx_t *path, *origin_path;
    uint64_t best_path_id = -1, origin_path_id = packet_out->po_path_id;

    xqc_bool_t reached_cwnd_check = XQC_FALSE;
    xqc_bool_t path_can_send = XQC_FALSE;
    double best_score = -1e9;

    if (cc_blocked) {
        *cc_blocked = XQC_FALSE;
    }

    xqc_owd_t ack_owd = 0, max_ack_owd = 0;
    xqc_usec_t now = xqc_monotonic_timestamp();
    xqc_list_for_each_safe(pos, next, &conn->conn_paths_list) {
        path = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
        if (path->path_state == XQC_PATH_STATE_ACTIVE
            && path->app_path_status != XQC_APP_PATH_STATUS_FROZEN
            && (path->path_id == origin_path_id
                || xqc_ack_v1_cross_path_is_active(path, now)))
        {
            if (xqc_ack_v1_get_candidate_ack_owd(
                    path->path_send_ctl, now,
                    path->path_id == origin_path_id, &ack_owd))
            {
                max_ack_owd = xqc_max(max_ack_owd, ack_owd);
            }
        }
    }

    xqc_list_for_each_safe(pos, next, &conn->conn_paths_list) {
        path = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
        if (path->path_state != XQC_PATH_STATE_ACTIVE
            || path->app_path_status == XQC_APP_PATH_STATUS_FROZEN
            || (reinject && packet_out->po_path_id == path->path_id))
        {
#ifdef XQC_DEBUG
            xqc_ack_v1_log_skip(conn, packet_out, path, origin_path_id, now,
                path->path_state != XQC_PATH_STATE_ACTIVE ? "path_state"
                : path->app_path_status == XQC_APP_PATH_STATUS_FROZEN
                    ? "frozen" : "reinject_origin");
#endif
            continue;
        }

        if (path->path_id != origin_path_id
            && !xqc_ack_v1_cross_path_is_active(path, now))
        {
#ifdef XQC_DEBUG
            xqc_ack_v1_log_skip(conn, packet_out, path, origin_path_id, now,
                "inactive_cross_path");
#endif
            continue;
        }

        if (!reached_cwnd_check) {
            reached_cwnd_check = XQC_TRUE;
            if (cc_blocked) {
                *cc_blocked = XQC_TRUE;
            }
        }

        path_can_send = xqc_scheduler_check_path_can_send(path, packet_out, check_cwnd);
        if (!path_can_send) {
#ifdef XQC_DEBUG
            xqc_ack_v1_log_skip(conn, packet_out, path, origin_path_id, now,
                "cannot_send");
#endif
            continue;
        }

        if (cc_blocked) {
            *cc_blocked = XQC_FALSE;
        }

        if (!xqc_ack_v1_get_measured_ack_owd(
                path->path_send_ctl, &ack_owd))
        {
#ifdef XQC_DEBUG
            xqc_ack_v1_log_skip(conn, packet_out, path, origin_path_id, now,
                "invalid_measurement");
#endif
            continue;
        }

        if (path->path_id != origin_path_id
            && !xqc_ack_v1_measurement_is_fresh(
                path->path_send_ctl, now))
        {
#ifdef XQC_DEBUG
            xqc_ack_v1_log_skip(conn, packet_out, path, origin_path_id, now,
                "stale_cross_measurement");
#endif
            continue;
        }

        double score = xqc_ack_v1_get_path_score(
            conn, path, ack_owd, max_ack_owd, origin_path_id);
#ifdef XQC_DEBUG
        xqc_send_ctl_t *send_ctl = path->path_send_ctl;
        xqc_ack_path_measurement_t *measurement =
            &send_ctl->ctl_ack_path_measurement;
        xqc_owd_t data_owd = measurement->smoothed_data_owd
            - measurement->clock_offset;
        xqc_log(conn->log, XQC_LOG_REPORT,
            "|ACK_SCHED_SCORE|largest_ack:%ui|origin:%ui|candidate:%ui|"
            "k:%.6f|is_origin:%d|skip:%ud|measurement_srtt_us:%ui|"
            "measurement_rttvar_us:%ui|sdata_owd_us:%i|clock_offset_us:%i|"
            "data_owd_us:%i|measurement_age_us:%ui|measurement_fresh:%d|"
            "samples:%ud|"
            "ack_owd_us:%i|max_ack_owd_us:%i|"
            "score:%.9f|best_before:%.9f|",
            packet_out->po_largest_ack, origin_path_id, path->path_id,
            conn->conn_settings.mp_ack_scheduler_params.k,
            path->path_id == origin_path_id, path->path_skip_sent_ack,
            measurement->srtt, measurement->rttvar,
            measurement->smoothed_data_owd, measurement->clock_offset,
            data_owd, now - measurement->update_time,
            xqc_ack_v1_measurement_is_fresh(send_ctl, now),
            measurement->sample_count, ack_owd, max_ack_owd, score,
            best_score);
#endif
        if (score > best_score) {
            best_score = score;
            best_path_id = path->path_id;
        }
    }

    origin_path = xqc_conn_find_path_by_path_id(conn, origin_path_id);
    if (best_path_id != (uint64_t) -1) {
        path = xqc_conn_find_path_by_path_id(conn, best_path_id);
        if (path) {
#ifdef XQC_DEBUG
            xqc_log(conn->log, XQC_LOG_REPORT,
                "|ACK_SCHED_DECISION|largest_ack:%ui|origin:%ui|"
                "selected:%ui|mode:scored|best_score:%.9f|"
                "origin_skip_before:%ud|",
                packet_out->po_largest_ack, origin_path_id, best_path_id,
                best_score,
                origin_path ? origin_path->path_skip_sent_ack : 0);
#endif
            if (origin_path) {
                origin_path->path_skip_sent_ack = best_path_id == origin_path_id
                    ? 0 : origin_path->path_skip_sent_ack + 1;
            }
            return path;
        }
    }

    if (origin_path
        && origin_path->path_state == XQC_PATH_STATE_ACTIVE
        && origin_path->app_path_status != XQC_APP_PATH_STATUS_FROZEN
        && !(reinject && origin_path->path_id == packet_out->po_path_id))
    {
        if (cc_blocked) {
            *cc_blocked = XQC_TRUE;
        }
        if (xqc_scheduler_check_path_can_send(
                origin_path, packet_out, check_cwnd))
        {
            if (cc_blocked) {
                *cc_blocked = XQC_FALSE;
            }
#ifdef XQC_DEBUG
            xqc_log(conn->log, XQC_LOG_REPORT,
                "|ACK_SCHED_DECISION|largest_ack:%ui|origin:%ui|"
                "selected:%ui|mode:fallback_origin|reason:no_scored_candidate|"
                "origin_skip_before:%ud|",
                packet_out->po_largest_ack, origin_path_id,
                origin_path->path_id, origin_path->path_skip_sent_ack);
#endif
            origin_path->path_skip_sent_ack = 0;
            return origin_path;
        }
    }

#ifdef XQC_DEBUG
    xqc_log(conn->log, XQC_LOG_REPORT,
        "|ACK_SCHED_DECISION|largest_ack:%ui|origin:%ui|selected:%ui|"
        "mode:none|reason:no_sendable_path|",
        packet_out->po_largest_ack, origin_path_id, XQC_MAX_UINT64_VALUE);
#endif
    return NULL;
}
