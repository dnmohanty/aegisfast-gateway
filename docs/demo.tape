Output docs/demo.gif

Set Shell "bash"
Set FontSize 14
Set Width 1200
Set Height 780
Set Padding 20
Set Theme "Catppuccin Mocha"
Set TypingSpeed 15ms
Set Framerate 24

Hide
Type `export GW="http://127.0.0.1:8000"`
Enter
Type `export AUTH="Authorization: Bearer $API_KEY"`
Enter
Type `export PS1='\[\e[1;36m\]aegisfast\[\e[0m\] $ '`
Enter
Type `clear`
Enter
Sleep 500ms
Show

Type `# 1. Live SSE Streaming (TTFT + rate-limit headers)`
Enter
Sleep 300ms
Type `curl -sN -D - "$GW/v1/chat/completions" -H "$AUTH" -H "Content-Type: application/json" -H "X-Mock-TTFT-Ms: 40" -H "X-Mock-Chunk-Delay-Ms: 60" -d '{"model":"mock-fast","stream":true,"max_tokens":3,"messages":[{"role":"user","content":"stream demo"}]}' | grep --line-buffered -iE "^(HTTP/|x-gateway-(provider|ttft-ms):|x-ratelimit-remaining:|data:)"`
Enter
Sleep 3s

Type `# 2. Canonical Exact-Hash Cache (MISS -> HIT, $0.000000)`
Enter
Sleep 300ms
Type `BODY='{"model":"mock-fast","temperature":0,"max_tokens":8,"messages":[{"role":"user","content":"cache demo"}]}'`
Enter
Sleep 300ms
Type `for i in 1 2; do echo "--- Call #$i ---"; curl -sD - -o /dev/null "$GW/v1/chat/completions" -H "$AUTH" -H "Content-Type: application/json" -d "$BODY" | grep -iE "^(HTTP/|x-cache:|x-cost-usd:)"; done`
Enter
Sleep 3s

Type `# 3. Inject 429 Storm on Primary -> Automatic Failover to Secondary`
Enter
Sleep 300ms
Type `curl -sf -X POST http://127.0.0.1:9001/internal/chaos -H "Content-Type: application/json" -d '{"force_status":429,"retry_after":10}' > /dev/null`
Enter
Sleep 1s
Type `curl -sD - -o /dev/null "$GW/v1/chat/completions" -H "$AUTH" -H "Content-Type: application/json" -d '{"model":"chaos-chat","max_tokens":6,"messages":[{"role":"user","content":"failover"}]}' | grep -iE "^(HTTP/|x-gateway-(primary-provider|provider|attempts|failover-reason):)"`
Enter
Sleep 4s
