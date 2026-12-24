---
title: The first Latvian check of an outage no longer uses the whole time limit.
readme: While the Latvian register's names file is down, the first check in an hour reads the older copy of the names beside the file instead of after it.
tests: backend +2
---
Follows the Latvian card fix of the same day. In production FUDEKS SIA and Latvenergo had their register card back, but the first check took 26 to 28 seconds, because the older copy of the former names was read only after the wait for the names file; checks in the following hour took 3 to 9 seconds. The two are now read together, and the wait for the file ends at 10 seconds even if the abandoned request is slow to cancel. Why production needs longer than a test machine for that first check was not found. Check after the deploy, more than an hour after the last failure, that `/lookup-source?lei=648800LW2D578BRRIY25&source_id=ur_latvia` answers in about 15 seconds or less.
