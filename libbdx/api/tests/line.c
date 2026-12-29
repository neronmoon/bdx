/* line CONFIG: every line of the input is "method parameters", every answer is a line. */
#include "../bdx.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int main(int argc, char **argv) {
    static char l[1 << 20];
    char *error = NULL;
    bdx_node *n = argc > 1 ? bdx_start(argv[1], &error) : NULL;
    if (!n) { fprintf(stderr, "%s\n", error ? error : "line CONFIG"); bdx_free(error); return 1; }
    while (fgets(l, sizeof l, stdin)) {
        l[strcspn(l, "\n")] = 0;
        char *p = strchr(l, ' ');
        if (p) *p++ = 0;
        char *a = strcmp(l, "next") ? bdx_call(n, l, p) : bdx_next(n, (uint32_t)atoi(p));
        puts(a ? a : "null");
        fflush(stdout);
        bdx_free(a);
    }
    bdx_stop(n);
    return 0;
}
