%% The state field compression's sender and receiver keep alike, shared by
%% trevrpc_fields, which holds the format and the receiver, and
%% trevrpc_fields_encoder, the sender.

%% Limits, fixed by the format.
%% The nested message types a direction may introduce, the direction's own
%% included.
-define(MAX_TYPES, 64).
%% The slots a direction may introduce.
-define(MAX_SLOTS, 256).
%% The layouts a direction keeps; a new one replaces the oldest.
-define(LAYOUTS, 32).
%% The fields one layout may have.
-define(MAX_LAYOUT_FIELDS, 128).
%% How deeply messages may nest, the direction's message being depth 0.
-define(MAX_DEPTH, 32).
%% The values a storing slot keeps, and their total size; a new value
%% replaces the oldest ones it needs room for.
-define(MAX_TABLE_ENTRIES, 128).
-define(MAX_TABLE_BYTES, 4096).
%% The longest string or bytes value a slot stores, and the longest nested
%% message.
-define(MAX_STORED_BYTES, 64).
-define(MAX_STORED_MESSAGE, 128).
%% The slots that may store values at the same time.
-define(MAX_STORING, 16).
%% The largest decimal exponent of a double or float slot.
-define(MAX_EXP, 9).

%% The encodings of integer slots, of fixed-width slots (decimal with
%% exponent `e` is ?FIXED_DECIMAL + e) and of string, bytes and message slots.
-define(INT_ZIGZAG_DELTA2, 4).
-define(FIXED_RAW, 0).
-define(FIXED_XOR, 1).
-define(FIXED_DECIMAL, 2).
-define(LITERAL, 0).
-define(STORED, 1).

-define(UINT64, 16#FFFFFFFFFFFFFFFF).

%% The kinds of fields, which modules that use this file name as `kind()`.
-define(KIND_TYPE, varint | i64 | i32 | bytes | message).

%% A slot's stored values, oldest first, numbered from the first ever stored.
%% A reference names a value by its age: 0 is the newest.
-record(table, {
    first = 0 :: non_neg_integer(),
    next = 0 :: non_neg_integer(),
    bytes = 0 :: non_neg_integer(),
    entries = #{} :: #{non_neg_integer() => binary()}
}).

-record(slot, {
    kind :: ?KIND_TYPE,
    mode = 0 :: 0..11,
    child = 0 :: non_neg_integer(),
    prev = 0 :: non_neg_integer(),
    delta = 0 :: non_neg_integer(),
    zdelta = 0 :: non_neg_integer(),
    prev_n = 0 :: integer(),
    table :: #table{} | undefined
}).

%% A layout: the type it belongs to, its fields' tags (as bytes) and slots,
%% in order, and for the sender its tags and kinds.
-record(layout, {
    type :: non_neg_integer(),
    steps :: [{binary(), non_neg_integer()}],
    key :: [{non_neg_integer(), ?KIND_TYPE}] | undefined
}).

%% The slots and layouts a direction has introduced.
-record(fields, {
    slots = #{} :: #{non_neg_integer() => #slot{}},
    count = 0 :: non_neg_integer(),
    %% Finds a layout entry's slot by its type, kind and tag.
    keys = #{} :: #{{non_neg_integer(), ?KIND_TYPE, non_neg_integer()} => non_neg_integer()},
    types = 1 :: pos_integer(),
    layouts :: tuple(),
    next_layout = 0 :: non_neg_integer(),
    storing = 0 :: non_neg_integer()
}).
