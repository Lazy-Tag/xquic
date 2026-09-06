#include "src/transport/scheduler/xqc_scheduler_ack_v2.h"

#include "src/transport/scheduler/xqc_scheduler_common.h"
#include "src/transport/xqc_send_ctl.h"

static xqc_path_ctx_t *
xqc_scheduler_get_ack_path_v2_ex(void *scheduler,
    xqc_connection_t *conn, xqc_packet_out_t *packet_out, int check_cwnd,
    int reinject, xqc_bool_t *cc_blocked, xqc_path_ctx_t *excluded_path)
{
    xqc_list_head_t *pos, *next;
    xqc_path_ctx_t *path, *best_path = NULL;
    xqc_usec_t path_srtt, best_srtt = 0;
    xqc_bool_t reached_cwnd_check = XQC_FALSE;

    if (cc_blocked) {
        *cc_blocked = XQC_FALSE;
    }

    xqc_list_for_each_safe(pos, next, &conn->conn_paths_list) {
        path = xqc_list_entry(pos, xqc_path_ctx_t, path_list);
        if (path->path_state != XQC_PATH_STATE_ACTIVE
            || path->app_path_status == XQC_APP_PATH_STATUS_FROZEN
            || path == excluded_path
            || (reinject && packet_out->po_path_id == path->path_id))
        {
            continue;
        }

        if (!reached_cwnd_check) {
            reached_cwnd_check = XQC_TRUE;
            if (cc_blocked) {
                *cc_blocked = XQC_TRUE;
            }
        }

        if (!xqc_scheduler_check_path_can_send(path, packet_out, check_cwnd)) {
            path->path_block_count++;
            continue;
        }

        if (cc_blocked) {
            *cc_blocked = XQC_FALSE;
        }

        path_srtt = xqc_send_ctl_get_srtt(path->path_send_ctl);
        if (best_path == NULL || path_srtt < best_srtt) {
            best_path = path;
            best_srtt = path_srtt;
        }
    }

    return best_path;
}

xqc_path_ctx_t *
xqc_scheduler_get_ack_path_v2(void *scheduler,
    xqc_connection_t *conn, xqc_packet_out_t *packet_out, int check_cwnd,
    int reinject, xqc_bool_t *cc_blocked)
{
    return xqc_scheduler_get_ack_path_v2_ex(
        scheduler, conn, packet_out, check_cwnd, reinject, cc_blocked, NULL);
}

xqc_path_ctx_t *
xqc_scheduler_get_ack_path_v2_redundant(void *scheduler,
    xqc_connection_t *conn, xqc_packet_out_t *packet_out, int check_cwnd,
    xqc_path_ctx_t *primary_path)
{
    return xqc_scheduler_get_ack_path_v2_ex(
        scheduler, conn, packet_out, check_cwnd, 0, NULL, primary_path);
}
