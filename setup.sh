Add-Content -Path setup.sh -Value @"

# Download required JAR files for Spark
echo "Downloading Spark JAR files..."
mkdir -p jars

JARS=(
  "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.367/aws-java-sdk-bundle-1.12.367.jar:jars/aws-java-sdk-bundle-1.12.367.jar"
  "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar:jars/hadoop-aws-3.3.4.jar"
)

for entry in `"`${JARS[@]}`"; do
  IFS=: read -r url file <<< "`$entry"
  if [ ! -f "`$file" ]; then
    echo "  Downloading `$file..."
    curl -sL "`$url" -o "`$file"
  else
    echo "  Already exists: `$file"
  fi
done
"@