"""Korean TextMeshPro title and body faces shared by Arena's menus and cards."""
import struct
from dataclasses import dataclass

if __package__:
    from . import arena_fonts
else:
    import arena_fonts


def _check(ok):
    if not ok:
        raise ValueError("현재 Arena의 한국어 글꼴 구조를 확인할 수 없습니다. 원본을 유지합니다.")


@dataclass(frozen=True)
class Item:
    identifier: int
    tag: int
    entry: int
    start: int
    size: int


class AssetFile:
    """Unity v22 with the optional type tree present in Arena's downloaded fonts."""

    def __init__(self, data, bundled=False):
        self.data = data
        self.bundled = bundled
        _check(64 < len(data) <= arena_fonts.LIMIT)
        _check(struct.unpack_from(">I", data, 8)[0] == 22 and data[16] == 0)
        length, self.base = struct.unpack_from(">QQ", data, 24)
        _check(length == len(data) and 48 < self.base < length)
        end = data.index(0, 48, 100)
        _check(data[48:end] == b"0.0.0" if bundled else data[48:end].startswith(b"6000.3."))
        tree, count = struct.unpack_from("<BI", data, end + 5)
        _check(tree == int(bundled) and 0 < count <= 256)
        pos, tags = end + 10, []
        for _ in range(count):
            tag, = struct.unpack_from("<i", data, pos)
            tags.append(tag)
            pos += 23 + (16 if tag == 114 else 0)
            if tree:
                nodes, strings = struct.unpack_from("<II", data, pos)
                pos += 8 + 32 * nodes + strings
                _check(nodes and pos + 4 <= self.base)
                pos += 4 + 4 * struct.unpack_from("<I", data, pos)[0]
                _check(pos <= self.base)
        count, = struct.unpack_from("<I", data, pos)
        pos = (pos + 7) & ~3
        _check(0 < count <= 10000 and pos + count * 24 <= self.base)
        items = []
        for entry in range(pos, pos + count * 24, 24):
            ident, offset, size, index = struct.unpack_from("<qQII", data, entry)
            _check(index < len(tags) and size <= length - self.base - offset)
            items.append(Item(ident, tags[index], entry, self.base + offset, size))
        self.items = sorted(items, key=lambda item: item.start)
        _check(len({i.identifier for i in items}) == len(items))
        cursor = self.base
        for item in self.items:
            _check(item.start == (cursor + 15) & ~15)
            cursor = item.start + item.size
        _check(cursor == length)

    def raw(self, item):
        return self.data[item.start:item.start + item.size]

    def find(self, tag, name):
        offset = 28 if tag == 114 else 0
        prefix = struct.pack("<I", len(name)) + name.encode("ascii")
        found = [i for i in self.items if i.tag == tag and
                 self.data.startswith(prefix, i.start + offset, i.start + i.size)]
        _check(len(found) == 1)
        return found[0]

    def replace(self, edits):
        output = bytearray(self.data[:self.base])
        for item in self.items:
            output.extend(bytes(-len(output) % 16))
            body = edits[item] if item in edits else self.raw(item)
            struct.pack_into("<QI", output, item.entry + 8, len(output) - self.base, len(body))
            output.extend(body)
        struct.pack_into(">Q", output, 24, len(output))
        result = bytes(output)
        check = AssetFile(result, self.bundled)
        for old, new in zip(self.items, check.items, strict=True):
            _check(old.identifier == new.identifier and old.tag == new.tag)
            _check(check.raw(new) == (edits[old] if old in edits else self.raw(old)))
        return result


def _source(raw, font):
    # The two Font objects have no embedded character or kerning arrays.
    _check(raw[80:88] == bytes(8) and raw[96:100] in (b"\0\1\0\0", b"OTTO"))
    old_size, = struct.unpack_from("<I", raw, 92)
    tail = 96 + ((old_size + 3) & ~3)
    _check(4096 <= old_size and tail <= len(raw))
    return raw[:92] + struct.pack("<I", len(font)) + font + bytes(-len(font) % 4) + raw[tail:]


@dataclass(frozen=True)
class TextLayout:
    scale: int
    source: int
    dynamic: bool
    characters: int
    fallbacks: int
    style: int


def _layout(raw):
    """Walk Arena's TMP 1.1.0 fields. Different scripts have different table sizes."""
    pos = 28

    def number():
        _check(pos + 4 <= len(raw))
        return struct.unpack_from("<I", raw, pos)[0]

    def array(width):
        nonlocal pos
        count = number()
        pos += 4 + ((count * width + 3) & ~3)
        _check(pos <= len(raw))

    array(1)  # name
    _check(raw[pos:pos + 12] == b"\x05\0\0\0" + b"1.1.0\0\0\0")
    pos += 16  # version and face index
    array(1)  # family
    array(1)  # style name
    scale = pos + 4
    pos += 72 + 12  # FaceInfo metrics, material
    for _ in range(3):
        array(1)  # source GUID, creation settings file name and GUID
    pos += 36
    for _ in range(3):
        array(1)  # character sequence and referenced GUIDs
    pos += 16
    source = pos
    pos += 12
    array(1)  # source path
    mode = number()
    _check(mode in (0, 1))
    pos += 8
    array(52)  # glyphs
    characters = pos
    array(16)
    array(12)  # atlas texture pointers
    pos += 32
    array(16)  # used and free rectangles
    array(16)
    # Font feature records. The first two can have variable-length glyph lists.
    for multiple in (True, False):
        count = number()
        pos += 4
        _check(count <= 4096)
        for _ in range(count):
            if multiple:
                pos += 4
            array(4)
            if not multiple:
                pos += 4
    for width in (44, 24, 24):
        array(width)
    pos += 4
    fallbacks = pos
    _check(number() <= 32)
    array(12)
    array(24)  # current and legacy font weight pairs
    array(24)
    _check(pos + 24 <= len(raw) and struct.unpack_from("<I", raw, pos + 20)[0] == 10)
    return TextLayout(scale, source, bool(mode), characters, fallbacks, pos)


def _route(raw, layout, face, pointer):
    """Give every printable character supported by the user font the same priority."""
    start, fallback = layout.characters, layout.fallbacks
    count, = struct.unpack_from("<I", raw, start)
    end = start + 4 + count * 16
    _check(end <= fallback)
    retained = bytearray()
    for at in range(start + 4, end, 16):
        kind, code = struct.unpack_from("<II", raw, at)
        _check(kind == 1 and code <= 0x10FFFF)
        # Keep layout controls, private-use symbols and unsupported script glyphs.
        if code <= 32 or not chr(code).isprintable() or not face.supportsCharacter(code):
            retained.extend(raw[at:at + 16])
    total, = struct.unpack_from("<I", raw, fallback)
    stop = fallback + 4 + 12 * total
    routes = [raw[i:i + 12] for i in range(fallback + 4, stop, 12)]
    ordered = [pointer] + [ref for ref in routes if ref != pointer]
    return (raw[:start] + struct.pack("<I", len(retained) // 16) + retained +
            raw[end:fallback] + struct.pack("<I", len(ordered)) + b"".join(ordered) + raw[stop:])


def _style(raw, layout, size, weight):
    _check(struct.unpack_from("<f", raw, layout.scale)[0] == 1.)
    out = bytearray(raw)
    struct.pack_into("<f", out, layout.scale, size / 100)
    for at in (layout.style, layout.style + 8):
        default, = struct.unpack_from("<f", raw, at)
        _check(-1 <= default <= 1)
        struct.pack_into("<f", out, at, default + weight * .12)
    return bytes(out)


def _material(raw, weight):
    out = bytearray(raw)
    for name, base in ((b"_WeightNormal", 0.), (b"_WeightBold", .75)):
        key = struct.pack("<I", len(name)) + name + bytes(-len(name) % 4)
        _check(raw.count(key) == 1)
        pos = raw.index(key) + len(key)
        _check(struct.unpack_from("<f", raw, pos)[0] == base)
        struct.pack_into("<f", out, pos, base + weight * .12)
    return bytes(out)


def _pair(resources, shared, font, face, size, weight, dependency=None):
    bundled = dependency is not None
    ui, sources = AssetFile(resources, bundled), AssetFile(shared, bundled)
    _check((dependency if bundled else b"sharedassets0.assets\0") in resources[:ui.base])
    ui_changes, font_changes = {}, {}
    destinations = {}
    for role, family in (("Default", "DFKMINCHO"), ("Title", "DFKGOTHIC")):
        label = "Font_" + role + "_KR"
        target = ui.find(114, label)
        dynamic = sources.find(114, label + "_DynamicFallback")
        original = sources.find(128, family + "-MD-WIN-KSC-H")
        dynamic_raw = sources.raw(dynamic)
        layout = _layout(dynamic_raw)
        _check(layout.dynamic and dynamic_raw.startswith(struct.pack("<iq", 0, original.identifier), layout.source))
        _check(struct.unpack_from("<I", dynamic_raw, layout.fallbacks)[0] == 0)
        destinations[role] = dynamic, original
        font_changes[dynamic] = _style(dynamic_raw, layout, size, weight)
        font_changes[original] = _source(sources.raw(original), font)
        for assets, edits, name, owner in (
            (ui, ui_changes, label + " Material", ui.raw(target)),
            (sources, font_changes, family + "-MD-WIN-KSC-H Atlas Material", dynamic_raw),
        ):
            material = assets.find(21, name)
            _check(struct.pack("<iq", 0, material.identifier) in owner)
            edits[material] = _material(assets.raw(material), weight)

    # UI and cards store the Latin base faces in different files. Local references
    # use file 0. Follow the game's existing external link for the other faces.
    external = 2 if bundled else 3
    required = {"Font_Default", "Font_Title", "Font_Default_KR", "Font_Title_KR"}
    for assets, edits, file_id in ((ui, ui_changes, external), (sources, font_changes, 0)):
        for item in assets.items:
            if item.tag == 21:
                raw = assets.raw(item)
                if raw.startswith((b"Font_Default_KR - ", b"Font_Title_KR - "), 4):
                    edits[item] = _material(raw, weight)
                continue
            if item.tag != 114 or item in edits or item.size < 128:
                continue
            raw = assets.raw(item)
            length, = struct.unpack_from("<I", raw, 28)
            if not 0 < length < 128:
                continue
            label = raw[32:32 + length]
            # Sprite sheets (mana, loyalty, tap etc.) and fallback-only fonts keep
            # their original data. Only TMP text faces are routed through the new font.
            if not (label.startswith(b"Font_") or label.endswith(b" SDF")):
                continue
            if label.endswith((b"_DynamicFallback", b"_MaterialMap")):
                continue
            if not raw.startswith(b"\x05\0\0\0" + b"1.1.0\0\0\0", 32 + ((length + 3) & ~3)):
                continue
            layout = _layout(raw)
            role = "Title" if label.startswith(b"Font_Title") else "Default"
            dynamic, original = destinations[role]
            pointer = struct.pack("<iq", file_id, dynamic.identifier)
            if label in (b"Font_Default_KR", b"Font_Title_KR"):
                # Verify the external reference before reusing its file id elsewhere.
                count, = struct.unpack_from("<I", raw, layout.fallbacks)
                first = layout.fallbacks + 4
                _check(pointer in [raw[i:i+12] for i in range(first, first + count * 12, 12)])
            styled = _style(raw, layout, size, weight)
            if layout.dynamic:
                # Standalone dynamic faces try their source before the fallback list.
                source = struct.pack("<iq", file_id, original.identifier)
                styled = styled[:layout.source] + source + styled[layout.source + 12:]
            changed = _route(styled, layout, face, pointer)
            check = _layout(changed)
            _check(changed.startswith(pointer, check.fallbacks + 4))
            edits[item] = changed
            required.discard(label.decode("ascii"))
    _check(not required)
    return ui.replace(ui_changes), sources.replace(font_changes)


def build(backups, font, size, weight):
    """Generate all four files from verified originals before any live rename."""
    arena_fonts.check_style(size, weight)
    face = arena_fonts.validate_font(font)
    result = {}
    result["ui_resources"], result["ui_shared"] = _pair(
        backups["ui_resources"].read_bytes(), backups["ui_shared"].read_bytes(), font, face, size, weight)
    fonts, shared, textures = arena_fonts.unpack_bundle(backups["fonts"].read_bytes())
    fields, cards, atlas = arena_fonts.unpack_bundle(backups["fields"].read_bytes())
    cards, shared = _pair(cards, shared, font, face, size, weight, fonts[2])
    result["fields"] = arena_fonts.pack_bundle(fields, cards, atlas)
    result["fonts"] = arena_fonts.pack_bundle(fonts, shared, textures)
    return result
