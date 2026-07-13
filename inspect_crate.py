import os
import tarfile
import io
import httpx

def main():
    crate_name = "predict-fun-sdk"
    print(f"Fetching crate info for {crate_name}...")
    
    # Get crate metadata to find the latest version
    headers = {"User-Agent": "predict-probe-agent/1.0 (contact@predict.fun)"}
    res = httpx.get(f"https://crates.io/api/v1/crates/{crate_name}", headers=headers)
    res.raise_for_status()
    data = res.json()
    
    latest_version = data["crate"]["max_version"]
    print(f"Latest version is {latest_version}")
    
    # Download tarball
    download_url = f"https://crates.io/api/v1/crates/{crate_name}/{latest_version}/download"
    print(f"Downloading tarball from {download_url}...")
    res = httpx.get(download_url, headers=headers, follow_redirects=True)
    res.raise_for_status()
    
    # Extract in memory and find files in src/ws
    print("Parsing tarball...")
    with tarfile.open(fileobj=io.BytesIO(res.content), mode="r:gz") as tar:
        for member in tar.getmembers():
            if "src/ws.rs" in member.name:
                print(f"\n--- FILE: {member.name} ---")
                f = tar.extractfile(member)
                if f:
                    content = f.read().decode("utf-8")
                    lines = content.splitlines()
                    for idx, line in enumerate(lines):
                        if "struct WsRawMessage" in line:
                            for offset in range(-2, 12):
                                print(f"{idx+offset}: {lines[idx+offset]}")

if __name__ == "__main__":
    main()
