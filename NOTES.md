# Lab 2 — Logical Clocks

**Student:** Marzhan Tolendiyeva (IT-2406)

**Team:** Individual work

## How to run my image

Run the following commands from the repository directory:

```
IMAGE=ghcr.io/tolendiyevamarzhan-ux/cdc-lab2:$(git rev-parse HEAD)
docker pull "$IMAGE"
IMAGE="$IMAGE" docker compose up -d
```

## One design decision and why

I used a separate FIFO queue and a background thread for each peer. This allows nodes to communicate without blocking client requests. If the network fails, messages are sent again. Sequence numbers prevent duplicate delivery.

## One bug I had, how I found it, and how it was fixed

During the initial Part 1 test, the server returned HTTP 404 for the POST /say request because the endpoint was not implemented in the starter code. I implemented the missing functionality and ran the tests again. All three Part 1 tests passed.

Fix: https://github.com/tolendiyevamarzhan-ux/cdc-lab2/commit/5d0073c