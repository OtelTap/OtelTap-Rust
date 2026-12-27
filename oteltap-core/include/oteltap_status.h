#ifndef OTELTAP_STATUS_H
#define OTELTAP_STATUS_H

#include <stdint.h>

typedef int32_t oteltap_status_t;

enum {
    OTELTAP_OK = 0,
    OTELTAP_START_FAILED = -1,
    OTELTAP_INVALID_HANDLE = -2,
    OTELTAP_INVALID_ARGUMENT = -3,
    OTELTAP_PORT_TAKEN = -4
};

#endif
