/* libbdx: everything besides starting and stopping is a method with parameters in JSON. */
#ifndef BDX_H
#define BDX_H
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
typedef struct bdx_node bdx_node;
/* {"dir": "..."} at least. NULL on failure, *error is then a message. */
bdx_node *bdx_start(const char *config_json, char **error);
/* The answer or {"error": "..."}. */
char *bdx_call(bdx_node *node, const char *method, const char *params_json);
/* The next event of the subscriptions, NULL if none came in time. */
char *bdx_next(bdx_node *node, uint32_t timeout_ms);
/* Frees any string that came from the functions above. */
void bdx_free(char *s);
void bdx_stop(bdx_node *node);
#ifdef __cplusplus
}
#endif
#endif
