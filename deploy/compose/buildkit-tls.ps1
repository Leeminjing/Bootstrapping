$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Get-Command openssl -ErrorAction Stop | Out-Null

$tlsRoot = Join-Path $PSScriptRoot 'tls'
if (Test-Path -LiteralPath $tlsRoot) {
    throw "A certificate directory already exists at $tlsRoot."
}
New-Item -ItemType Directory -Path $tlsRoot | Out-Null
Push-Location -LiteralPath $tlsRoot
try {
    New-Item -ItemType Directory -Path 'buildkit', 'client' | Out-Null
    openssl req -x509 -newkey rsa:3072 -nodes -sha256 -days 30 -subj '/CN=Bootstrapping Local BuildKit CA' -keyout ca.key -out ca.crt -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign'
    openssl req -new -newkey rsa:2048 -nodes -subj '/CN=localhost' -keyout buildkit/tls.key -out buildkit/tls.csr
    @(
        'basicConstraints=critical,CA:FALSE'
        'keyUsage=critical,digitalSignature,keyEncipherment'
        'extendedKeyUsage=serverAuth'
        'subjectAltName=DNS:localhost,DNS:buildkit,IP:127.0.0.1'
    ) | Set-Content -LiteralPath buildkit/tls.ext -Encoding ascii
    openssl x509 -req -in buildkit/tls.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out buildkit/tls.crt -days 30 -sha256 -extfile buildkit/tls.ext
    openssl req -new -newkey rsa:2048 -nodes -subj '/CN=Bootstrapping Local BuildKit Client' -keyout client/tls.key -out client/tls.csr
    @(
        'basicConstraints=critical,CA:FALSE'
        'keyUsage=critical,digitalSignature'
        'extendedKeyUsage=clientAuth'
    ) | Set-Content -LiteralPath client/tls.ext -Encoding ascii
    openssl x509 -req -in client/tls.csr -CA ca.crt -CAkey ca.key -CAserial ca.srl -out client/tls.crt -days 30 -sha256 -extfile client/tls.ext
    Copy-Item -LiteralPath ca.crt -Destination buildkit/ca.crt
    Copy-Item -LiteralPath ca.crt -Destination client/ca.crt
    openssl verify -CAfile ca.crt -purpose sslserver buildkit/tls.crt
    openssl verify -CAfile ca.crt -purpose sslclient client/tls.crt
    Remove-Item -LiteralPath ca.key, ca.srl, buildkit/tls.csr, buildkit/tls.ext, client/tls.csr, client/tls.ext
}
finally {
    Pop-Location
}
