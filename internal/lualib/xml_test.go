package lualib

import "testing"

func TestXMLDecodeEncode(t *testing.T) {
	s := newCoreState(t)
	script := `
local doc = bcn.xml.decode([==[<?xml version="1.0"?>
<msg type="3"><img aeskey="k" len="12"/><item>one</item><item><![CDATA[two & <b>]]></item></msg>]==])
assert(doc.name == "msg" and doc.attrs.type == "3" and doc.text == "")
assert(bcn.json.is_array(doc.children) and #doc.children == 3)
local img, first, second = doc.children[1], doc.children[2], doc.children[3]
assert(img.name == "img" and img.attrs.aeskey == "k" and img.attrs.len == "12" and #img.children == 0)
assert(first.name == "item" and first.text == "one")
assert(second.name == "item" and second.text == "two & <b>")
assert(bcn.xml.decode("<a x:y='1'/>").attrs["x:y"] == "1")

local out = bcn.xml.encode(doc)
assert(out == '<msg type="3"><img aeskey="k" len="12"></img><item>one</item><item>two &amp; &lt;b&gt;</item></msg>', out)
local again = bcn.xml.decode(out)
assert(again.children[3].text == "two & <b>")
assert(bcn.xml.encode({ name = "a", attrs = { b = "2", a = "1" }, text = "t" }) == '<a a="1" b="2">t</a>')
assert(bcn.xml.encode({ name = "e" }) == "<e></e>")

for _, bad in ipairs { "", "text", "<a>", "<a></b>", "<a/><b/>", "<a/>trailing" } do
	assert(not pcall(bcn.xml.decode, bad), bad)
end
assert(not pcall(bcn.xml.encode, { attrs = {} }))
assert(not pcall(bcn.xml.encode, { name = "a", attrs = { k = 1 } }))
`
	if _, err := s.DoString(script); err != nil {
		t.Fatal(err)
	}
}

func TestZlib(t *testing.T) {
	s := newCoreState(t)
	script := `
local z = bcn.zlib
for _, data in ipairs { "", "hello", string.rep("abc", 10000) } do
	assert(z.decompress(z.compress(data)) == data)
	assert(z.decompress(z.compress(data, 9)) == data)
end
assert(#z.compress(string.rep("a", 100000)) < 1000)
assert(not pcall(z.decompress, "not zlib"))
assert(not pcall(z.compress, "x", 42))
`
	if _, err := s.DoString(script); err != nil {
		t.Fatal(err)
	}
}

func TestZlibDecompressStopsAtMemoryLimit(t *testing.T) {
	s := newCoreState(t)
	setGlobalString(t, s, "n", "")
	if _, err := s.DoString(`
local w = string.rep("\0", 1 << 20)
local parts = {}
for i = 1, 65 do parts[i] = w end
local bomb = bcn.zlib.compress(table.concat(parts))
parts, w = nil, nil
collectgarbage()
local ok, err = pcall(bcn.zlib.decompress, bomb)
assert(not ok and tostring(err):find("memory limit"), tostring(err))
`); err != nil {
		t.Fatal(err)
	}
}
