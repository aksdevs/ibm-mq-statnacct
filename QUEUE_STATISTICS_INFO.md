# IBM MQ Queue Statistics - Last PUT/GET Timestamps

## Why are last_get_date/time and last_put_date/time empty?

The PCF query **is working correctly** and requesting these attributes:
- MQCACF_LAST_GET_DATE (3128)
- MQCACF_LAST_GET_TIME (3129)  
- MQCACF_LAST_PUT_DATE (3130)
- MQCACF_LAST_PUT_TIME (3131)

IBM MQ **returns** these attributes in the response, but they are **empty strings** because queue statistics collection is not enabled for the queues.

## Solution: Enable Queue Statistics

### Option 1: Enable for specific queue (TEST.Q1)

```bash
runmqsc MQQM1
ALTER QLOCAL('TEST.Q1') STATQ(ON)
END
```

### Option 2: Enable for all queues in queue manager

```bash
runmqsc MQQM1
ALTER QMGR STATQ(ON)
END
```

Then set individual queues to use queue manager setting:
```bash
runmqsc MQQM1
ALTER QLOCAL('TEST.Q1') STATQ(QMGR)
ALTER QLOCAL('TEST.Q2') STATQ(QMGR)
END
```

### Option 3: Enable when creating new queues

```bash
runmqsc MQQM1
DEFINE QLOCAL('NEW.QUEUE') STATQ(ON)
END
```

## STATQ Values

- `ON` (2): Queue statistics enabled - tracks last PUT/GET times
- `OFF` (1): Queue statistics disabled - no timestamp tracking  
- `QMGR` (0): Use queue manager setting (default)

## After enabling STATQ

Once enabled, IBM MQ will start tracking:
- Last GET date/time: When a message was last retrieved
- Last PUT date/time: When a message was last added

These timestamps will then populate in:
- CSV exports
- Prometheus `queue_last_get_timestamp` and `queue_last_put_timestamp` metrics

## Note

The statistics are collected **after** STATQ is enabled. Existing activity before enabling won't show timestamps.
