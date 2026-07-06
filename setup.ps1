Add-Content -Path setup.ps1 -Value @"

# Download required JAR files for Spark
Write-Host "Downloading Spark JAR files..." -ForegroundColor Cyan
New-Item -ItemType Directory -Path .\jars -Force | Out-Null

`$jars = @(
    @{url="https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.367/aws-java-sdk-bundle-1.12.367.jar"; file="jars/aws-java-sdk-bundle-1.12.367.jar"},
    @{url="https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"; file="jars/hadoop-aws-3.3.4.jar"}
)

foreach (`$j in `$jars) {
    if (-not (Test-Path `$j.file)) {
        Write-Host "  Downloading `$(`$j.file)..."
        Invoke-WebRequest -Uri `$j.url -OutFile `$j.file
    } else {
        Write-Host "  Already exists: `$(`$j.file)"
    }
}
"@