# Task 13: trust and receipts (needs Task 12)

## Part A: trust
- Save which device produced each accepted result.
- New devices are checked more often; the rate falls with correct history, never to zero.
- When a device is caught, recheck everything it produced. A committed result never changes: an unfinished job with a false result is failed and resubmitted; a finished one is marked as tainted.
- Measure false results accepted and extra work done, with 0, 10 and 30% cheaters.

## Part B: receipts
- Each finished job has a receipt: hashes of module, inputs and outputs, device ids, what was rechecked, signed by the coordinator.
- `orbit-cli verify receipt.json` checks the signature and reruns random tasks locally.
