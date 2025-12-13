$tcpServer = Start-Process java -ArgumentList "TCPServer", "-port", "9001", "-key", "tcp_key", "-value", "100" -PassThru -NoNewWindow
$udpServer = Start-Process java -ArgumentList "UDPServer", "-port", "9002", "-key", "udp_key", "-value", "200" -PassThru -NoNewWindow
Start-Sleep -Seconds 2

$proxy = Start-Process java -ArgumentList "Proxy", "-port", "8000", "-server", "localhost", "9001", "-server", "localhost", "9002" -PassThru -NoNewWindow
Start-Sleep -Seconds 5

Write-Host "--- Test 1: TCP Client -> Proxy ---"
java TCPClient -address localhost -port 8000 -command GET NAMES
java TCPClient -address localhost -port 8000 -command GET VALUE tcp_key
java TCPClient -address localhost -port 8000 -command GET VALUE udp_key

Write-Host "`n--- Test 2: UDP Client -> Proxy ---"
java UDPClient -address localhost -port 8000 -command GET NAMES
java UDPClient -address localhost -port 8000 -command GET VALUE tcp_key
java UDPClient -address localhost -port 8000 -command GET VALUE udp_key

Write-Host "`n--- Closing ---"
# Send QUIT to Proxy (which should propagate)
java TCPClient -address localhost -port 8000 -command QUIT

Start-Sleep -Seconds 2

# Force kill if still running
Stop-Process -Id $tcpServer.Id -ErrorAction SilentlyContinue
Stop-Process -Id $udpServer.Id -ErrorAction SilentlyContinue
Stop-Process -Id $proxy.Id -ErrorAction SilentlyContinue
