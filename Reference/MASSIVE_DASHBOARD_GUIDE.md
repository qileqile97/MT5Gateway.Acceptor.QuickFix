# Reading the Massive WebSocket Dashboard

## Messages
How many quotes (price updates) Massive is sending you per second.
- Steady line (around 1,000-2,000/s) = healthy, data is flowing.
- Sudden drop to 0 = the feed stopped (connection broke).

- Our log records frames per minute, for example:
  [2026-06-26 15:16:23.115] [TICKSTAT] subscribed=409 frames=99849/60s received=346 moved=318 static=28 silent=63
- 99,849 frames / 60 = about 1,664 per second.
- Massive's graph at that time = about 1,500-2,000 messages per second.
- Our ~1,664/s sits inside that range, so we are reading everything Massive sends (not falling behind).
- The rate changes with market activity, so always compare the same time window.

## Bytes
The same incoming flow, measured in data volume (bytes per second) instead of message count.
- Normal = a few hundred kB/s.
- 0 bytes = Massive is sending you no data (the incoming feed has stopped - the pipe is dead).
- If bytes are 0 before the disconnect, the connection went silent (a stall) before it dropped.

## Buffer
How many messages are waiting in Massive's server, queued because you haven't read them yet (a backlog).
- 0 = you are reading as fast as they send = healthy (keeping up).
- Climbing or staying high = you are falling behind (a slow consumer) -> Massive may drop you.
- A single big spike right at the disconnect = not a slow consumer; it is the backlog piling up the
  instant the connection breaks, then discarded. 
