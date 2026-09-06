#ifndef _XQC_SCHEDULER_ACK_V2_H_INCLUDED_
#define _XQC_SCHEDULER_ACK_V2_H_INCLUDED_

#include <xquic/xquic.h>
#include <xquic/xquic_typedef.h>
#include "src/transport/xqc_multipath.h"
#include "src/transport/xqc_packet_out.h"

xqc_path_ctx_t *xqc_scheduler_get_ack_path_v2(void *scheduler,
    xqc_connection_t *conn, xqc_packet_out_t *packet_out, int check_cwnd,
    int reinject, xqc_bool_t *cc_blocked);

xqc_path_ctx_t *xqc_scheduler_get_ack_path_v2_redundant(void *scheduler,
    xqc_connection_t *conn, xqc_packet_out_t *packet_out, int check_cwnd,
    xqc_path_ctx_t *primary_path);

#endif
