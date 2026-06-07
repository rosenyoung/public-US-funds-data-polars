#!/bin/bash

# ---------------------------------------------------------
# Configuration
# ---------------------------------------------------------
BASE_URL="https://www.sec.gov/files/dera/data/form-n-cen-data-sets"

BASE_DIR=$1
EMAIL=$2
QUARTERS=$3
ZIP_DIR="$BASE_DIR/ncen_zips"

echo "Using BASE_DIR: $BASE_DIR"
echo "Using EMAIL: $EMAIL"
echo "Processing quarters: $QUARTERS"

mkdir -p "$ZIP_DIR"

# ---------------------------------------------------------
# Function: Download and unzip SEC N-CEN files
# ---------------------------------------------------------
download_and_unzip() {
  local quarter=$1
  local zip_name="${quarter}_ncen.zip"
  local zip_path="$ZIP_DIR/$zip_name"
  local unzip_dir="$BASE_DIR/${quarter}"
  local sentinel="$unzip_dir/.extract_success"

  if [[ -f "$sentinel" ]]; then
    echo "Already extracted: $quarter"
    return 0
  fi

  rm -rf "$unzip_dir"
  mkdir -p "$unzip_dir"

  echo "Downloading $zip_name ..."
  curl -fL --retry 3 --retry-delay 5 --retry-max-time 600 \
    -A "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36 ($EMAIL)" \
    -H "From: $EMAIL" \
    "$BASE_URL/$zip_name" \
    -o "$zip_path"

  curl_status=$?
  size=$(stat -c%s "$zip_path" 2>/dev/null || stat -f%z "$zip_path" 2>/dev/null)
  if [[ $curl_status -ne 0 || -z "$size" || $size -lt 100000 ]]; then
    echo "Failed to download or too small: $quarter"
    rm -f "$zip_path"
    rm -rf "$unzip_dir"
    return 1
  fi

  echo "Testing $zip_name ..."
  unzip -t "$zip_path"
  if [[ $? -ne 0 ]]; then
    echo "Zip integrity check failed: $quarter"
    rm -rf "$unzip_dir"
    return 1
  fi

  echo "Unzipping to $unzip_dir ..."
  unzip -q "$zip_path" -d "$unzip_dir"
  if [[ $? -ne 0 ]]; then
    echo "Unzipping failed: $quarter"
    rm -rf "$unzip_dir"
    return 1
  fi

  if [[ ! -f "$unzip_dir/ncen_metadata.json" || ! -f "$unzip_dir/SUBMISSION.tsv" ]]; then
    echo "Missing required extracted files for $quarter"
    rm -rf "$unzip_dir"
    return 1
  fi

  touch "$sentinel"
  echo "Successfully extracted $quarter."
  return 0
}

# ---------------------------------------------------------
# Execute main loop: process each quarter
# ---------------------------------------------------------
failed=0
for quarter in $QUARTERS; do
  download_and_unzip "$quarter" || failed=1
done

exit $failed
