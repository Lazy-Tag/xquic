#ifndef _XQC_SCHEDULER_ACK_V1_H_INCLUDED_
#define _XQC_SCHEDULER_ACK_V1_H_INCLUDED_

#include <xquic/xquic.h>
#include <xquic/xquic_typedef.h>
#include "src/transport/xqc_multipath.h"
#include "src/transport/xqc_packet_out.h"

xqc_bool_t xqc_ack_v1_get_ack_owd(xqc_send_ctl_t *send_ctl,
    xqc_owd_t *ack_owd);

xqc_bool_t xqc_ack_v1_get_ack_owd_at(xqc_send_ctl_t *send_ctl,
    xqc_usec_t now, xqc_owd_t *ack_owd);

xqc_bool_t xqc_ack_v1_get_candidate_ack_owd(xqc_send_ctl_t *send_ctl,
    xqc_usec_t now, xqc_bool_t is_origin_path, xqc_owd_t *ack_owd);

xqc_path_ctx_t *xqc_scheduler_get_ack_path_v1(void *scheduler,
    xqc_connection_t *conn, xqc_packet_out_t *packet_out, int check_cwnd,
    int reinject, xqc_bool_t *cc_blocked);

#endif
