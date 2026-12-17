# Single replacement group for the interrupted 512/s comparison

The original 01:59:31.902 UTC request remains the only clock origin.
Stop work by 02:21:31, finish snapshot by 02:24:31 and remove by 02:29:31.
Carry forward the original acceptance criteria. Use only the first two
blocks, B three and A two at 512/s. No sweep, repeats or capacity claim.
Budget 100 s provisioning, 65 s setup and 2 x (40 seed and startup,
96 placement, 55 load and audit, 48 control) = 643 seconds before capture.
Retain a three-minute drain and export reserve and five-minute cleanup.
Use a shorter automatic 13-minute shutdown and private 780 s job timeout.
The first attempt cost 0.00590534 including allowances. At catalog maximum
0.1146/h plus 0.02 per node-hour, the remaining 20 minutes cost 0.1346.
Linux amd64 setup reached all three mise installs and otelop version.
Local memory protection stopped the container before k6 and AESGCM checks.
Those two commands passed separately offline on macOS. Full remote setup
is uncertain. Failure output now carries fixed diagnostic tokens.
Tue Dec 15 02:09:59 UTC 2026
