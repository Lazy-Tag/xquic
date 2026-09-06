/**
 * Chorus server-side scheduler.
 *
 * Implements the server-side subset from Chorus (MobiCom '24):
 *   - CD: one-shot per-stream path ratios proportional to predicted bandwidth.
 *   - FC: sedate rescheduling with Equation (7) when exactly one path has
 *     additional CWND after accounting for inflight and assigned-unsent data.
 *
 * Server-to-client path-ratio feedback and client-side bandwidth prediction
 * are intentionally outside this implementation.
 *
 * Reinjection remains controlled by the configured Chorus reinjection
 * controller, which consumes the client's expected transmission time.
 */

#include "src/transport/scheduler/xqc_scheduler_chorus.h"

#include "src/transport/scheduler/xqc_scheduler_ack_v1.h"
#include "src/transport/scheduler/xqc_scheduler_common.h"
#include "src/transport/xqc_conn.h"
#include "src/transport/xqc_packet_out.h"
#include "src/transport/xqc_send_ctl.h"
#include "src/transport/xqc_stream.h"

#include <math.h>
#include <stdint.h>
#include <string.h>

#define XQC_CHORUS_PATH_COUNT             2
#define XQC_CHORUS_MAX_STREAM_STATES      64
#define XQC_CHORUS_BW_UPDATE_INTERVAL_US  200000
#define XQC_CHORUS_BW_EWMA_GAIN           0.25
#define XQC_CHORUS_MIN_RATE_BPS           1.0
#define XQC_CHORUS_RATIO_EPS               1e-9

typedef struct {
    xqc_bool_t valid;
    xqc_stream_id_t stream_id;
    uint64_t path_id[XQC_CHORUS_PATH_COUNT];
    double ratio[XQC_CHORUS_PATH_COUNT];
    uint64_t assigned_bytes[XQC_CHORUS_PATH_COUNT];
    uint64_t touch_seq;
    uint32_t reschedule_count;
} xqc_chorus_stream_state_t;

typedef struct {
    double path_rate_Bps[XQC_MAX_PATHS_COUNT];
    xqc_usec_t last_bw_update;
    uint64_t touch_seq;
    xqc_chorus_stream_state_t streams[XQC_CHORUS_MAX_STREAM_STATES];
} xqc_chorus_scheduler_t;

static size_t
xqc_chorus_scheduler_size(void)
{
    return sizeof(xqc_chorus_scheduler_t);
}

static void
xqc_chorus_scheduler_init(void *scheduler, xqc_log_t *log,
                          xqc_scheduler_params_t *params)
{
    (void)log;
    (void)params;
    if (scheduler) {
        memset(scheduler, 0, sizeof(xqc_chorus_scheduler_t));
    }
}

static xqc_bool_t
xqc_chorus_path_eligible(xqc_path_ctx_t *path, xqc_packet_out_t *packet_out,
                         int reinject)
{
    return path
           && path->path_state == XQC_PATH_STATE_ACTIVE
           && path->app_path_status == XQC_APP_PATH_STATUS_AVAILABLE
           && (!reinject || packet_out->po_path_id != path->path_id);
}

static double
xqc_chorus_raw_path_rate_Bps(xqc_path_ctx_t *path)
{
    uint64_t rate = xqc_send_ctl_get_est_bw(path->path_send_ctl);
    if (rate == 0 && path->path_bandwidth > 0) {
        rate = path->path_bandwidth / 8;
    }
    return rate > 0 ? (double)rate : XQC_CHORUS_MIN_RATE_BPS;
}

static void
xqc_chorus_update_path_rates(xqc_chorus_scheduler_t *sched,
                             xqc_connection_t *conn, xqc_usec_t now)
{
    if (sched->last_bw_update != 0
        && now - sched->last_bw_update < XQC_CHORUS_BW_UPDATE_INTERVAL_US)
    {
        return;
    }

    xqc_list_head_t *pos, *next;
    xqc_path_ctx_t *path;
    xqc_list_for_each_safe(pos, next, &conn->conn_paths_list) {
        path = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
        if (path->path_id >= XQC_MAX_PATHS_COUNT || !path->path_send_ctl) {
            continue;
        }

        double sample = xqc_chorus_raw_path_rate_Bps(path);
        double *estimate = &sched->path_rate_Bps[path->path_id];
        if (!(*estimate > 0.0)) {
            *estimate = sample;
        } else {
            *estimate = (1.0 - XQC_CHORUS_BW_EWMA_GAIN) * *estimate
                        + XQC_CHORUS_BW_EWMA_GAIN * sample;
        }
    }
    sched->last_bw_update = now;
}

static double
xqc_chorus_path_rate_Bps(xqc_chorus_scheduler_t *sched,
                         xqc_path_ctx_t *path)
{
    if (path->path_id < XQC_MAX_PATHS_COUNT
        && sched->path_rate_Bps[path->path_id] > 0.0)
    {
        return sched->path_rate_Bps[path->path_id];
    }
    return xqc_chorus_raw_path_rate_Bps(path);
}

static uint32_t
xqc_chorus_collect_paths(xqc_chorus_scheduler_t *sched,
                         xqc_connection_t *conn,
                         xqc_packet_out_t *packet_out, int reinject,
                         xqc_path_ctx_t *paths[XQC_CHORUS_PATH_COUNT])
{
    uint32_t count = 0;
    xqc_list_head_t *pos, *next;
    xqc_path_ctx_t *path;

    xqc_list_for_each_safe(pos, next, &conn->conn_paths_list) {
        path = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
        if (!xqc_chorus_path_eligible(path, packet_out, reinject)) {
            continue;
        }

        if (count < XQC_CHORUS_PATH_COUNT) {
            paths[count++] = path;
        } else {
            double rate = xqc_chorus_path_rate_Bps(sched, path);
            uint32_t slow = xqc_chorus_path_rate_Bps(sched, paths[0])
                            <= xqc_chorus_path_rate_Bps(sched, paths[1]) ? 0 : 1;
            if (rate > xqc_chorus_path_rate_Bps(sched, paths[slow])) {
                paths[slow] = path;
            }
        }
    }

    if (count == XQC_CHORUS_PATH_COUNT
        && xqc_chorus_path_rate_Bps(sched, paths[1])
           > xqc_chorus_path_rate_Bps(sched, paths[0]))
    {
        path = paths[0];
        paths[0] = paths[1];
        paths[1] = path;
    }
    return count;
}

static uint64_t
xqc_chorus_packet_stream_bytes(xqc_packet_out_t *packet_out,
                               xqc_stream_id_t stream_id)
{
    uint64_t bytes = 0;
    for (uint32_t i = 0; i < XQC_MAX_STREAM_FRAME_IN_PO; ++i) {
        xqc_po_stream_frame_t *frame = &packet_out->po_stream_frames[i];
        if (frame->ps_is_used && !frame->ps_is_reset
            && frame->ps_stream_id == stream_id)
        {
            bytes += frame->ps_length;
        }
    }
    return bytes > 0 ? bytes : packet_out->po_used_size;
}

static uint64_t
xqc_chorus_path_stream_unsent_bytes(xqc_path_ctx_t *path,
                                    xqc_stream_id_t stream_id)
{
    if (!path) return 0;

    uint64_t bytes = 0;
    xqc_list_head_t *pos, *next;
    xqc_packet_out_t *packet_out;
    xqc_list_for_each_safe(pos, next,
                           &path->path_schedule_buf[XQC_SEND_TYPE_NORMAL])
    {
        packet_out = xqc_list_entry(pos, xqc_packet_out_t, po_list);
        if (packet_out->po_stream_id == stream_id
            && (packet_out->po_frame_types & XQC_FRAME_BIT_STREAM))
        {
            bytes += xqc_chorus_packet_stream_bytes(packet_out, stream_id);
        }
    }
    return bytes;
}

static uint64_t
xqc_chorus_path_extra_cwnd(xqc_path_ctx_t *path)
{
    xqc_send_ctl_t *send_ctl = path->path_send_ctl;
    uint64_t cwnd = send_ctl->ctl_cong_callback->xqc_cong_ctl_get_cwnd(
        send_ctl->ctl_cong);
    uint64_t used = send_ctl->ctl_bytes_in_flight + path->path_schedule_bytes;
    return cwnd > used ? cwnd - used : 0;
}

static uint64_t
xqc_chorus_retrieve_stream_unsent(xqc_path_ctx_t *path,
                                   xqc_stream_id_t stream_id,
                                   xqc_list_head_t *unsent)
{
    uint64_t bytes = 0;
    xqc_list_head_t *pos, *next;
    xqc_packet_out_t *packet_out;
    xqc_list_for_each_safe(pos, next,
                           &path->path_schedule_buf[XQC_SEND_TYPE_NORMAL])
    {
        packet_out = xqc_list_entry(pos, xqc_packet_out_t, po_list);
        if (packet_out->po_stream_id != stream_id
            || !(packet_out->po_frame_types & XQC_FRAME_BIT_STREAM))
        {
            continue;
        }

        bytes += xqc_chorus_packet_stream_bytes(packet_out, stream_id);
        xqc_path_send_buffer_remove(path, packet_out);
        xqc_list_add_tail(&packet_out->po_list, unsent);
    }
    return bytes;
}

static xqc_chorus_stream_state_t *
xqc_chorus_stream_state(xqc_chorus_scheduler_t *sched,
                        xqc_connection_t *conn, xqc_stream_id_t stream_id)
{
    xqc_chorus_stream_state_t *free_slot = NULL;
    xqc_chorus_stream_state_t *oldest = NULL;

    for (uint32_t i = 0; i < XQC_CHORUS_MAX_STREAM_STATES; ++i) {
        xqc_chorus_stream_state_t *state = &sched->streams[i];
        if (state->valid && state->stream_id == stream_id) {
            state->touch_seq = ++sched->touch_seq;
            return state;
        }
        if (!state->valid && !free_slot) {
            free_slot = state;
            continue;
        }
        if (state->valid) {
            xqc_stream_t *tracked =
                xqc_find_stream_by_id(state->stream_id, conn->streams_hash);
            if ((!tracked
                 || (tracked->stream_sent_fin
                     && xqc_list_empty(&tracked->stream_send_queue)
                     && xqc_chorus_path_stream_unsent_bytes(
                            xqc_conn_find_path_by_path_id(
                                conn, state->path_id[0]), state->stream_id) == 0
                     && xqc_chorus_path_stream_unsent_bytes(
                            xqc_conn_find_path_by_path_id(
                                conn, state->path_id[1]), state->stream_id) == 0))
                && !free_slot)
            {
                free_slot = state;
            }
            if (!oldest || state->touch_seq < oldest->touch_seq) {
                oldest = state;
            }
        }
    }

    xqc_chorus_stream_state_t *state = free_slot ? free_slot : oldest;
    if (!state) {
        return NULL;
    }
    memset(state, 0, sizeof(*state));
    state->valid = XQC_TRUE;
    state->stream_id = stream_id;
    state->touch_seq = ++sched->touch_seq;
    return state;
}

static xqc_bool_t
xqc_chorus_same_path_pair(xqc_chorus_stream_state_t *state,
                          xqc_path_ctx_t *paths[XQC_CHORUS_PATH_COUNT])
{
    if (state->path_id[0] == paths[0]->path_id
        && state->path_id[1] == paths[1]->path_id)
    {
        return XQC_TRUE;
    }
    if (state->path_id[0] == paths[1]->path_id
        && state->path_id[1] == paths[0]->path_id)
    {
        xqc_path_ctx_t *tmp = paths[0];
        paths[0] = paths[1];
        paths[1] = tmp;
        return XQC_TRUE;
    }
    return XQC_FALSE;
}

static void
xqc_chorus_start_cd(xqc_chorus_scheduler_t *sched,
                    xqc_connection_t *conn,
                    xqc_chorus_stream_state_t *state,
                    xqc_stream_t *stream,
                    xqc_path_ctx_t *paths[XQC_CHORUS_PATH_COUNT])
{
    double rate0 = xqc_chorus_path_rate_Bps(sched, paths[0]);
    double rate1 = xqc_chorus_path_rate_Bps(sched, paths[1]);
    double total = rate0 + rate1;

    state->path_id[0] = paths[0]->path_id;
    state->path_id[1] = paths[1]->path_id;
    state->ratio[0] = total > 0.0 ? rate0 / total : 0.5;
    state->ratio[1] = 1.0 - state->ratio[0];
    state->assigned_bytes[0] = 0;
    state->assigned_bytes[1] = 0;
    state->reschedule_count = 0;
    stream->chorus_path_ids[0] = state->path_id[0];
    stream->chorus_path_ids[1] = state->path_id[1];
    stream->chorus_path_ratios[0] = state->ratio[0];
    stream->chorus_path_ratios[1] = state->ratio[1];

    xqc_log(conn->log, XQC_LOG_INFO,
            "|CHORUS CD|stream:%ui|fast_path:%ui|slow_path:%ui|"
            "fast_bw_Bps:%.3f|slow_bw_Bps:%.3f|alpha:%.6f|",
            state->stream_id, state->path_id[0], state->path_id[1],
            rate0, rate1, state->ratio[0]);
}

static uint32_t
xqc_chorus_ratio_path(xqc_chorus_stream_state_t *state, uint64_t bytes)
{
    double score0 = state->ratio[0] > XQC_CHORUS_RATIO_EPS
                    ? ((double)state->assigned_bytes[0] + bytes)
                      / state->ratio[0]
                    : HUGE_VAL;
    double score1 = state->ratio[1] > XQC_CHORUS_RATIO_EPS
                    ? ((double)state->assigned_bytes[1] + bytes)
                      / state->ratio[1]
                    : HUGE_VAL;
    return score0 <= score1 ? 0 : 1;
}

static void
xqc_chorus_sedate_reschedule(xqc_chorus_scheduler_t *sched,
                             xqc_connection_t *conn,
                             xqc_chorus_stream_state_t *state,
                             xqc_stream_t *stream,
                             xqc_path_ctx_t *paths[XQC_CHORUS_PATH_COUNT])
{
    double rate0 = xqc_chorus_path_rate_Bps(sched, paths[0]);
    double rate1 = xqc_chorus_path_rate_Bps(sched, paths[1]);
    double total = rate0 + rate1;
    double rtt0 = (double)xqc_send_ctl_get_srtt(paths[0]->path_send_ctl) / 1e6;
    double rtt1 = (double)xqc_send_ctl_get_srtt(paths[1]->path_send_ctl) / 1e6;

    xqc_list_head_t unsent_packets;
    xqc_init_list_head(&unsent_packets);
    uint64_t unsent_bytes =
        xqc_chorus_retrieve_stream_unsent(paths[0], stream->stream_id,
                                          &unsent_packets);
    unsent_bytes +=
        xqc_chorus_retrieve_stream_unsent(paths[1], stream->stream_id,
                                          &unsent_packets);
    double unsent = (double)unsent_bytes;
    if (!(unsent > 0.0)) return;

    double alpha = total > 0.0 ? rate0 / total : 0.5;
    if (total > 0.0 && unsent > 0.0) {
        alpha += rate0 * rate1 * (rtt1 - rtt0) / (unsent * total);
    }
    if (alpha < 0.0) alpha = 0.0;
    if (alpha > 1.0) alpha = 1.0;

    state->ratio[0] = alpha;
    state->ratio[1] = 1.0 - alpha;
    state->assigned_bytes[0] = 0;
    state->assigned_bytes[1] = 0;
    state->reschedule_count++;
    stream->chorus_path_ids[0] = state->path_id[0];
    stream->chorus_path_ids[1] = state->path_id[1];
    stream->chorus_path_ratios[0] = state->ratio[0];
    stream->chorus_path_ratios[1] = state->ratio[1];

    xqc_list_head_t *pos, *next;
    xqc_packet_out_t *packet_out;
    xqc_list_for_each_safe(pos, next, &unsent_packets) {
        packet_out = xqc_list_entry(pos, xqc_packet_out_t, po_list);
        uint64_t bytes =
            xqc_chorus_packet_stream_bytes(packet_out, stream->stream_id);
        uint32_t desired = xqc_chorus_ratio_path(state, bytes);
        state->assigned_bytes[desired] += bytes;
        xqc_path_send_buffer_append(
            paths[desired], packet_out,
            &paths[desired]->path_schedule_buf[XQC_SEND_TYPE_NORMAL]);
    }

    xqc_log(conn->log, XQC_LOG_INFO,
            "|CHORUS FC|stream:%ui|count:%ud|remaining:%f|"
            "path0:%ui|bw0_Bps:%.3f|rtt0:%.6f|path1:%ui|"
            "bw1_Bps:%.3f|rtt1:%.6f|alpha:%.6f|",
            state->stream_id, state->reschedule_count, unsent,
            state->path_id[0], rate0, rtt0, state->path_id[1], rate1,
            rtt1, alpha);
}

static void
xqc_chorus_maybe_sedate_reschedule(xqc_chorus_scheduler_t *sched,
                                    xqc_connection_t *conn,
                                    xqc_chorus_stream_state_t *state)
{
    if (!state->valid) return;

    xqc_stream_t *stream =
        xqc_find_stream_by_id(state->stream_id, conn->streams_hash);
    if (!stream) return;

    xqc_path_ctx_t *paths[XQC_CHORUS_PATH_COUNT] = {
        xqc_conn_find_path_by_path_id(conn, state->path_id[0]),
        xqc_conn_find_path_by_path_id(conn, state->path_id[1]),
    };
    if (!xqc_chorus_path_eligible(paths[0], NULL, 0)
        || !xqc_chorus_path_eligible(paths[1], NULL, 0)
        || !paths[0]->path_send_ctl || !paths[1]->path_send_ctl)
    {
        return;
    }

    uint64_t unsent0 =
        xqc_chorus_path_stream_unsent_bytes(paths[0], state->stream_id);
    uint64_t unsent1 =
        xqc_chorus_path_stream_unsent_bytes(paths[1], state->stream_id);
    if (unsent0 + unsent1 == 0) return;

    xqc_bool_t extra0 = xqc_chorus_path_extra_cwnd(paths[0]) > 0;
    xqc_bool_t extra1 = xqc_chorus_path_extra_cwnd(paths[1]) > 0;
    if (extra0 == extra1) return;

    if (xqc_chorus_path_rate_Bps(sched, paths[1])
        > xqc_chorus_path_rate_Bps(sched, paths[0]))
    {
        xqc_path_ctx_t *tmp = paths[0];
        paths[0] = paths[1];
        paths[1] = tmp;
        state->path_id[0] = paths[0]->path_id;
        state->path_id[1] = paths[1]->path_id;
    }
    xqc_chorus_sedate_reschedule(sched, conn, state, stream, paths);
}

static void
xqc_chorus_scheduler_handle_conn_event(void *scheduler,
    xqc_connection_t *conn, xqc_scheduler_conn_event_t event, void *event_arg)
{
    (void)event_arg;
    if (!scheduler || !conn || event != XQC_SCHED_EVENT_CONN_ROUND_START) {
        return;
    }

    xqc_chorus_scheduler_t *sched = scheduler;
    xqc_chorus_update_path_rates(sched, conn, xqc_monotonic_timestamp());
    for (uint32_t i = 0; i < XQC_CHORUS_MAX_STREAM_STATES; ++i) {
        xqc_chorus_maybe_sedate_reschedule(sched, conn, &sched->streams[i]);
    }
}

static xqc_path_ctx_t *
xqc_chorus_fallback_path(xqc_connection_t *conn,
                         xqc_packet_out_t *packet_out, int check_cwnd,
                         int reinject, xqc_bool_t *cc_blocked,
                         xqc_path_ctx_t *specific_path)
{
    xqc_path_ctx_t *best = NULL;
    xqc_list_head_t *pos, *next;
    xqc_path_ctx_t *path;
    xqc_bool_t reached = XQC_FALSE;

    xqc_list_for_each_safe(pos, next, &conn->conn_paths_list) {
        path = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
        if (!xqc_chorus_path_eligible(path, packet_out, reinject)) {
            continue;
        }
        reached = XQC_TRUE;
        if (!xqc_scheduler_check_path_can_send(path, packet_out, check_cwnd)) {
            continue;
        }
        if (specific_path) {
            if (path == specific_path) return path;
            continue;
        }
        if (!best || xqc_send_ctl_get_srtt(path->path_send_ctl)
                     < xqc_send_ctl_get_srtt(best->path_send_ctl))
        {
            best = path;
        }
    }
    if (cc_blocked) *cc_blocked = reached && !best;
    return best;
}

static xqc_path_ctx_t *
xqc_chorus_scheduler_get_path(void *scheduler, xqc_connection_t *conn,
    xqc_packet_out_t *packet_out, int check_cwnd, int reinject,
    xqc_bool_t *cc_blocked, xqc_path_ctx_t *specific_path)
{
    xqc_chorus_scheduler_t *sched = scheduler;
    if (cc_blocked) *cc_blocked = XQC_FALSE;
    if (!sched || !conn || !packet_out) return NULL;

    xqc_usec_t now = xqc_monotonic_timestamp();
    xqc_chorus_update_path_rates(sched, conn, now);

    if (!(packet_out->po_frame_types & XQC_FRAME_BIT_STREAM)
        || specific_path || reinject)
    {
        return xqc_chorus_fallback_path(conn, packet_out, check_cwnd,
                                        reinject, cc_blocked, specific_path);
    }

    xqc_stream_t *stream =
        xqc_find_stream_by_id(packet_out->po_stream_id, conn->streams_hash);
    if (!stream) {
        return xqc_chorus_fallback_path(conn, packet_out, check_cwnd,
                                        reinject, cc_blocked, specific_path);
    }

    xqc_path_ctx_t *paths[XQC_CHORUS_PATH_COUNT] = {0};
    uint32_t path_count =
        xqc_chorus_collect_paths(sched, conn, packet_out, 0, paths);
    if (path_count < XQC_CHORUS_PATH_COUNT) {
        return xqc_chorus_fallback_path(conn, packet_out, check_cwnd,
                                        0, cc_blocked, specific_path);
    }

    xqc_chorus_stream_state_t *state =
        xqc_chorus_stream_state(sched, conn, stream->stream_id);
    if (!state) return NULL;
    if (state->ratio[0] + state->ratio[1] <= XQC_CHORUS_RATIO_EPS
        || !xqc_chorus_same_path_pair(state, paths))
    {
        xqc_chorus_start_cd(sched, conn, state, stream, paths);
    }

    uint64_t bytes =
        xqc_chorus_packet_stream_bytes(packet_out, stream->stream_id);
    uint32_t desired = xqc_chorus_ratio_path(state, bytes);

    state->assigned_bytes[desired] += bytes;
    xqc_log(conn->log, XQC_LOG_DEBUG,
            "|CHORUS choose|stream:%ui|path:%ui|bytes:%ui|"
            "assigned0:%ui|assigned1:%ui|ratio0:%.6f|ratio1:%.6f|",
            state->stream_id, paths[desired]->path_id, bytes,
            state->assigned_bytes[0], state->assigned_bytes[1],
            state->ratio[0], state->ratio[1]);
    return paths[desired];
}

const xqc_scheduler_callback_t xqc_chorus_scheduler_cb = {
    .xqc_scheduler_size         = xqc_chorus_scheduler_size,
    .xqc_scheduler_init         = xqc_chorus_scheduler_init,
    .xqc_scheduler_get_path     = xqc_chorus_scheduler_get_path,
    .xqc_scheduler_get_ack_path = xqc_scheduler_get_ack_path_v1,
    .xqc_scheduler_handle_conn_event =
        xqc_chorus_scheduler_handle_conn_event,
};
