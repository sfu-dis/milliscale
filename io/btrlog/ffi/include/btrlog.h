#ifndef BTRLOG_H
#define BTRLOG_H
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif

#define BTRLOG_OK        0
#define BTRLOG_TIMEOUT   1
#define BTRLOG_EINVAL   -1
#define BTRLOG_EFAILED  -2
#define BTRLOG_ECLOSED  -3

typedef struct btrlog_client btrlog_client;

typedef struct btrlog_config {
    const char* const* server_ips;
    size_t             server_count;
    const char*        self_ip;
    uint16_t           server_port;  /* 0 = 3000 */
    uint32_t           stripes;      /* Concurrent journal count，0 = 8 */
    uint32_t           chunk_size;   /* 0 = 60000 */
    uint32_t           per_message_timeout_ms;  /* 0 = 30 */
    uint32_t           per_message_retries;     /* 0 = 10 */
    uint32_t           threads;      /* Client threads; streams are spread over them round-robin. 0 = 4 */
} btrlog_config;

/* Appends do not copy: [data, data + len) must stay valid and unchanged until
 * the returned seq is durable (is_durable / wait / durable_upto), even if the
 * stream is closed before that. */

btrlog_client* btrlog_open(const btrlog_config* cfg);
int      btrlog_append(btrlog_client* c, const void* data, size_t len, uint64_t* seq_out);
uint64_t btrlog_durable_upto(const btrlog_client* c);
int      btrlog_is_durable(const btrlog_client* c, uint64_t seq);
int      btrlog_wait(const btrlog_client* c, uint64_t seq, uint64_t timeout_us);
int      btrlog_failed(const btrlog_client* c);
void     btrlog_close(btrlog_client* c, int shutdown_servers);
size_t   btrlog_last_error(char* buf, size_t len);

typedef struct btrlog_stream btrlog_stream;

btrlog_stream* btrlog_stream_open(btrlog_client* c, uint32_t journals);
int      btrlog_stream_append(btrlog_stream* s, const void* data, size_t len, uint64_t* seq_out);
uint64_t btrlog_stream_durable_upto(const btrlog_stream* s);
int      btrlog_stream_is_durable(const btrlog_stream* s, uint64_t seq);
int      btrlog_stream_wait(const btrlog_stream* s, uint64_t seq, uint64_t timeout_us);
void     btrlog_stream_close(btrlog_stream* s);

#ifdef __cplusplus
}
#endif
#endif
