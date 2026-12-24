-- version_newer tells whether version a is higher than version b. Versions are uint64
-- in decimal, compared as strings: a Lua number is a double and can't tell close
-- versions above 2^53 apart. From 2^63 on the stream broker writes them as negative
-- int64, and must keep to it: nodes of different releases read each other's versions.
local function version_newer(a, b)
    local a_negative, b_negative = string.sub(a, 1, 1) == "-", string.sub(b, 1, 1) == "-"
    if a_negative ~= b_negative then
        return a_negative
    end
    if a_negative then
        a, b = b, a -- The negative number with the lower digits is the higher one.
    end
    return #a > #b or (#a == #b and a > b)
end
