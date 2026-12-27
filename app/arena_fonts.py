"""Launcher typefaces and the two UnityFS v8 containers for Arena card text."""
import re
import struct
import zlib
from pathlib import Path

import lz4.block
from PySide6.QtGui import QRawFont

FONTS = {
    "나눔고딕": "NanumGothic",
    "나눔명조": "NanumMyeongjo",
    "마루 부리": "MaruBuri",
    "나눔손글씨 펜": "NanumPen",
    "나눔손글씨 붓": "NanumBrush",
    "나눔바른펜": "NanumBarunpen",
    "나눔스퀘어": "NanumSquare",
}
LIMIT = 160 * 1024 * 1024
SIZES = range(85, 121, 5)
WEIGHTS = {"얇게": -1, "보통": 0, "약간 굵게": 1, "굵게": 2}


def check_style(size, weight):
    if type(size) is not int or size not in SIZES or type(weight) is not int or weight not in WEIGHTS.values():
        raise ValueError("글꼴 크기와 굵기를 다시 선택하세요.")


def preset(label):
    name = FONTS[label]
    return Path(__file__).resolve().parent / "fonts" / name / (name + "-Regular.ttf")


def validate_font(font):
    if not 4096 <= len(font) <= 32 * 1024 * 1024 or font[:4] not in (b"\0\1\0\0", b"OTTO"):
        raise ValueError("32MB 이내의 TTF 또는 OTF 파일을 선택하세요.")
    face = QRawFont(font, 32.0)
    if not face.isValid() or not all(face.supportsCharacter(ord(c)) for c in "한글매직대지생물"):
        raise ValueError("선택한 글꼴에서 한글을 확인할 수 없습니다.")
    return face


def require(condition):
    if not condition:
        raise ValueError("Arena 글꼴 백업의 구조가 올바르지 않습니다. 게임 파일을 확인하세요.")


def _blocks(blob, unpack=False):
    """Read uncompressed blocks. Verification alone does not need a payload copy."""
    require(blob[:12] == b"UnityFS\0\0\0\0\x08")
    head = blob.index(0, blob.index(0, 12) + 1) + 1
    size, packed, raw, flags = struct.unpack_from(">QIII", blob, head)
    require(size == len(blob) <= LIMIT and flags in (0x242, 0x243) and 0 < raw <= 1048576)
    pos = (head + 35) & ~15
    require(0 < packed <= len(blob) - pos)
    info = lz4.block.decompress(blob[pos:pos + packed], uncompressed_size=raw)
    require(len(info) == raw and raw >= 20)
    count, = struct.unpack_from(">I", info, 16)
    require(0 < count <= 8192 and 20 + 10 * count <= len(info))
    pos = (pos + packed + 15) & ~15
    total = crc = 0
    payload = bytearray()
    for i in range(count):
        length, compressed, kind = struct.unpack_from(">IIH", info, 20 + 10 * i)
        total += length
        require(0 < length <= 4194304 and total <= LIMIT and 0 < compressed <= len(blob) - pos)
        block = blob[pos:pos + compressed]
        pos += compressed
        mode = kind & 63
        require(mode in (0, 2, 3))
        if mode:
            block = lz4.block.decompress(block, uncompressed_size=length)
        require(len(block) == length)
        crc = zlib.crc32(block, crc)
        if unpack:
            payload.extend(block)
    require(pos == len(blob))
    return crc, blob[:head], info[20 + count * 10:], payload


def bundle_crc(blob):
    return f"{_blocks(blob)[0]:08x}"


def unpack_bundle(blob):
    """Only the contiguous CAB and companion texture stream used by Korean fonts."""
    crc, header, directory, data = _blocks(blob, unpack=True)
    require(len(directory) >= 4 and struct.unpack_from(">I", directory)[0] == 2)
    cursor, offset = 4, 0
    names = []
    for expected in (4, 0):
        require(cursor + 20 < len(directory))
        start, length, kind = struct.unpack_from(">QQI", directory, cursor)
        require(start == offset and kind == expected and 0 < length <= len(data) - start)
        end = directory.index(0, cursor + 20)
        names.append(directory[cursor + 20:end])
        cursor, offset = end + 1, offset + length
    require(cursor == len(directory) and offset == len(data))
    require(re.fullmatch(rb"CAB-[0-9a-f]{32}", names[0]) and names[1] == names[0] + b".resS")
    split = len(data) - length
    return (crc, header, names[0]), bytes(data[:split]), bytes(data[split:])


def _stream_padding(crc, expected):
    # Unity's content catalogue stores the CRC32 of both concatenated members.
    # Reserve a word beyond the last texture, leaving every texture byte intact.
    word = expected ^ 0xffffffff
    for _ in range(32):
        high = word >> 31
        word = ((word ^ (0xedb88320 if high else 0)) << 1) | high
    return struct.pack("<I", word ^ crc ^ 0xffffffff)


def pack_bundle(meta, asset, textures):
    crc, header, name = meta
    require(0 < len(asset) and 0 < len(textures) and len(asset) + len(textures) + 4 <= LIMIT)
    data = asset + textures
    data += _stream_padding(zlib.crc32(data), crc)
    step = 128 * 1024
    count = (len(data) + step - 1) // step
    info = bytearray(bytes(16) + struct.pack(">I", count))
    body = bytearray()
    for start in range(0, len(data), step):
        block = data[start:start + step]
        compressed = lz4.block.compress(block, store_size=False)
        mode = 2 if len(compressed) < len(block) else 0
        chunk = compressed if mode else block
        info.extend(struct.pack(">IIH", len(block), len(chunk), mode))
        body.extend(chunk)
    info.extend(struct.pack(">IQQI", 2, 0, len(asset), 4) + name + b"\0")
    info.extend(struct.pack(">QQI", len(asset), len(textures) + 4, 0) + name + b".resS\0")
    packed = lz4.block.compress(info, store_size=False)
    size = ((len(header) + 35) & ~15) + ((len(packed) + 15) & ~15) + len(body)
    prefix = header + struct.pack(">QIII", size, len(packed), len(info), 0x242)
    result = prefix + bytes(-len(prefix) % 16) + packed + bytes(-len(packed) % 16) + body
    checked, cab, stream = unpack_bundle(result)
    require(checked == meta and cab == asset and stream == data[len(asset):])
    return result


def verify_backup(path, name):
    expected = re.fullmatch(r"(?:Fonts|Bucket_Card\.FieldFont_0)_([0-9a-f]{8})-.*\.mtga", name, re.I)
    require(expected and 0 < path.stat().st_size <= LIMIT)
    try:
        crc = bundle_crc(path.read_bytes())
    except (ValueError, struct.error, lz4.block.LZ4BlockError) as exc:
        raise ValueError("글꼴 백업의 무결성을 확인할 수 없습니다. 게임 파일을 확인하세요.") from exc
    if crc != expected[1].lower():
        raise ValueError("글꼴 백업의 CRC가 Arena 원본과 다릅니다. 복원을 중단했습니다.")
