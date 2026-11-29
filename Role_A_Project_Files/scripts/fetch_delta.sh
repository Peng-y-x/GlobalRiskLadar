set -eu
for artifact in delta-spark_2.12 delta-storage; do
  file="$artifact-3.3.3.jar"
  url="https://repo.maven.apache.org/maven2/io/delta/$artifact/3.3.3/$file"
  curl -fsSL --retry 2 --max-time 80 "$url" -o "deps/$file.part"
  hash=$(curl -fsSL --max-time 30 "$url.sha1")
  printf '%s  %s\n' "$hash" "deps/$file.part" | sha1sum -c -
  mv "deps/$file.part" "deps/$file"
done
sha256sum deps/*.jar > delta-jars.sha256
