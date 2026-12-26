import time
from datetime import datetime
from proto_util import assemble_proto, aes_encrypt, parse_proto

CLIENT_VERSION = "1.135.3"
RELEASE_VERSION = "OB56"
REGION_DEFAULT = "SG"
GETLOGIN_HOST_IND = "client.ind.freefiremobile.com"
GETLOGIN_HOST_OTHER = "client.ind.freefiremobile.com"

FIELD_94 = (
    "KqsHT5MBY79p5BkHU7gXnLO87Dnz2DCdyFER7oFJSwOmfsO3zITK/+eGJM47v9GpPcyWg"
    "/jWyaRFNaZEYntv66Fc2Z3HCaCUDjfSIjgpB1XCUrdC"
)

FIELD_108_HEX = (
    "474752450101010071020000b71a36d81e6c85948ec6d11e28c3c95d2cc7b43d33face8e41"
    "6473efe9adb8801e96e4c9a4f6bb2ade2e535afca479cad8d5eb3847b4bbf6b43dde8389"
    "00f3e34874c12603ffbe82b5c8a542aad4900986c4a9c87c8d5beeedacc3ff8ec5a8ea69"
    "a255ef8b4b960acf83bb15750798d9ea59f601bf0a13e7f2724ce926ad3b5db819978e56"
    "e12b2fa8a0966828fe242c62417e287fbe4501148b064a25e47fcb34566f656a732d3290"
    "80a35ff3cf4428699b4d7deaccd2b65a1291fea201e7f14a97ec298c424e45c6655d39f7"
    "8de51bc0b8e62c771bb604ebcab4223536a87c08d368fe8c9a3fb3f3a6f41724a0935ca0"
    "c9a1205be59444197cc269a7a440aa11978a3b0b7cab25795350e721386938c0d9e63b83"
    "0db73a77be5df80a2c9cb4f2f6efac24d86f4c404df729cf985e09e1d4df7e24fcd5003e"
    "8e79367d8e16630b36a2485fae2d42df8b828b573df4b9ed3a1af671e8de6add92041fa6"
    "7a4f7f1ce2c7a1409f9c0e69183c49c4c722806c9822ffd022d4ac4a9b0dd5708c3250"
    "02a05726f96297e8f1e32cce4a3f8bf7b56cb17d02d1e62b2047ffac74adbb7f5cafb118"
    "108b7538a6561b8f87594f5480c9561e7a594cd8f4cb1b8abaa198ee175c7a28e7658d67"
    "fea0c782a1c281d4c7b5a61511d3f80007bda0e61319ced80a150e99dde76be294751198"
    "cb7e065d4a54ddfbc6783d339689a3fedeb3d7ecda364780ed44e9cba0acd48d85e5210c"
    "b7f4cf44ea585def989d43897481a2271fa4f13296bf2944afd810cce29e0bfba569a299"
    "4991e9d9dd0f3ddc34484a3bff4bcdc8ef58e971eb207836ace8d4ae137717792938206e"
    "a07d3f534583cb4b69dfe30d025ece5bf8afb4797628513800098aff10a4a382ae521c38"
    "84149ae45e1d0b977a7b2676ce31eb627033a8a64fd9469e1b6ccadbd9"
)

FIELD_108 = bytes.fromhex(FIELD_108_HEX)


def build_getlogindata_payload(token, open_id, region=REGION_DEFAULT, platform=4):
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    return {
        3:  now,
        4:  "free fire",
        5:  1,
        7:  CLIENT_VERSION,
        8:  "Android OS 13 / API-33 (TP1A.220624.014/00WW_3_39R)",
        9:  "Handheld",
        10: "45412",
        11: "WIFI",
        12: 1280,
        13: 720,
        14: "360",
        15: "ARM64 FP ASIMD AES | 2352 | 8",
        16: 5460,
        17: "Mali-G610",
        18: "OpenGL ES 3.2 v1.g18p0-01eac0.b33b817028390e264da1d545106aea44",
        19: "Google|5ac7e8a5-a5d9-4fd7-92d9-4e7a63e49874",
        20: "45.43.32.136",
        21: "en",
        22: open_id,
        23: str(platform),
        24: "Handheld",
        25: "Nokia Nokia G10",
        26: region.upper(),
        29: token,
        30: 1,
        41: "45412",
        42: "WIFI",
        57: "7428b253defc164018c604a1ebbfebdf",
        60: 28294,
        61: 25314,
        62: 2268,
        64: 25442,
        65: 28294,
        66: 25442,
        67: 28294,
        73: 1,
        74: "/data/app/~~-mErar03--5K0DUxMgnYfg==/com.garena.game.ffi-sfX3lzLuop7lL8lN15uj4Q==/lib/arm64",
        76: 3,
        77: "c36f629f511d029e451d306176defc22|/data/app/~~-mErar03--5K0DUxMgnYfg==/com.garena.game.ffi-sfX3lzLuop7lL8lN15uj4Q==/base.apk",
        78: 3,
        79: 2,
        81: "64",
        83: "2019121492",
        85: 3,
        86: "OpenGLES2",
        87: 8191,
        88: 4,
        90: "Hong Kong",
        92: 3394,
        93: "android",
        94: FIELD_94.encode("utf-8"),
        95: 2000000,
        96: '{"cur_rate":[30,45,60],"support_etc2":false}',
        97: 1,
        98: 1,
        99: "0",
        100: str(platform),
        102: b"",
        104: 33603,
        105: 1,
        106: ("https://dl.cdn.freefiremobile.com/live/ABHotUpdates/"
              "|https://dl-core.cdn.freefiremobile.com/live/ABHotUpdates/"
              "|6a424c8e961f5b2ca2bb70259b5a2685"),
        107: "1.4ef81b4991eb0446",
        108: FIELD_108,
    }


def build_getlogindata_body(token, open_id, region=REGION_DEFAULT, platform=4):
    return aes_encrypt(assemble_proto(build_getlogindata_payload(token, open_id, region, platform)))


def build_getlogindata_headers(encrypted, token, region=REGION_DEFAULT, release_version=RELEASE_VERSION):
    host = GETLOGIN_HOST_IND if region.upper() == "IND" else GETLOGIN_HOST_OTHER
    return {
        "Host": host,
        "User-Agent": "UnityPlayer/2022.3.47f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
        "Accept": "*/*",
        "Accept-Encoding": "deflate, gzip",
        "Authorization": f"Bearer {token}",
        "X-GA": "v1 1",
        "ReleaseVersion": release_version,
        "Content-Type": "application/octet-stream",
        "X-Unity-Version": "2022.3.47f1",
    }


def send_getlogindata(session, token, open_id, region=REGION_DEFAULT, platform=4, release_version=RELEASE_VERSION):
    encrypted = build_getlogindata_body(token, open_id, region, platform)
    headers = build_getlogindata_headers(encrypted, token, region, release_version)
    host = GETLOGIN_HOST_IND if region.upper() == "IND" else GETLOGIN_HOST_OTHER
    url = f"https://{host}/GetLoginData"
    resp = session.post(url, headers=headers, data=encrypted, verify=False, timeout=30)
    return resp.status_code, resp.content


def parse_getlogindata_response(content):
    p = parse_proto(content)
    return {
        "account_uid":     p.get(1, 0),
        "region":          p.get(3, ""),
        "account_name":    p.get(4, ""),
        "online_ip_port":  p.get(14, ""),
        "clan_id":         p.get(20, 0),
        "account_ip_port": p.get(32, ""),
    }