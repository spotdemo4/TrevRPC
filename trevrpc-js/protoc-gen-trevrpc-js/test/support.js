// What the tests share: generator modules written byte by byte, which stand in for the real one.

/** Unsigned LEB128, as WebAssembly encodes counts and sizes. */
export function uleb(value) {
  const bytes = [];
  do {
    let byte = value & 0x7f;
    value >>>= 7;
    if (value !== 0) {
      byte |= 0x80;
    }
    bytes.push(byte);
  } while (value !== 0);
  return bytes;
}

/** Signed LEB128, as `i32.const` encodes its operand. */
export function sleb(value) {
  const bytes = [];
  for (;;) {
    const byte = value & 0x7f;
    value >>= 7;
    if ((value === 0 && (byte & 0x40) === 0) || (value === -1 && (byte & 0x40) !== 0)) {
      bytes.push(byte);
      return bytes;
    }
    bytes.push(byte | 0x80);
  }
}

const I32Const = 0x41;
const Unreachable = 0x00;
const End = 0x0b;

/** Instructions that return `value` from a function. */
export const returns = (value) => [I32Const, ...sleb(value)];
/** An instruction that traps. */
export const traps = [Unreachable];
/** Instructions of `generate` that call it again until the stack overflows. */
export const recurses = [0x10, 1];

/** Where a test module keeps its output; the request goes at RequestAddress. */
const OutputAddress = 16;
const RequestAddress = 1024;

/** The magic number and version every module starts with. */
export const Preamble = [0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];

const section = (id, content) => [id, ...uleb(content.length), ...content];
const vector = (items) => [...uleb(items.length), ...items.flat()];
const name = (text) => vector([...new TextEncoder().encode(text)].map((byte) => [byte]));
const body = (instructions) => vector([0x00, ...instructions, End].map((byte) => [byte]));

/**
 * A module that exports what the generator module does: its memory, with `output` in it, and
 * `output` and `output_length` as the generator's are, `generate`, which runs `generate`'s
 * instructions, such as `returns(1)` or `traps`, and `input`, which runs `input`'s, by default
 * returning where the request goes.
 *
 * @param {{ input?: number[], generate: number[], output: string }} options
 * @returns {Uint8Array}
 */
export function generatorModule({ input = returns(RequestAddress), generate, output }) {
  const outputBytes = [...new TextEncoder().encode(output)];
  const i32 = 0x7f;
  return new Uint8Array([
    ...Preamble,
    // types: (i32) -> i32, () -> i32
    ...section(
      0x01,
      vector([
        [0x60, 1, i32, 1, i32],
        [0x60, 0, 1, i32],
      ]),
    ),
    // functions: input, generate, output, output_length
    ...section(0x03, vector([[0], [1], [1], [1]])),
    // memory: one page
    ...section(0x05, vector([[0x00, 1]])),
    ...section(
      0x07,
      vector([
        [...name("memory"), 0x02, 0],
        [...name("input"), 0x00, 0],
        [...name("generate"), 0x00, 1],
        [...name("output"), 0x00, 2],
        [...name("output_length"), 0x00, 3],
      ]),
    ),
    ...section(
      0x0a,
      vector([
        body(input),
        body(generate),
        body(returns(OutputAddress)),
        body(returns(outputBytes.length)),
      ]),
    ),
    // data: the output, at OutputAddress
    ...section(
      0x0b,
      vector([[0x00, ...returns(OutputAddress), End, ...uleb(outputBytes.length), ...outputBytes]]),
    ),
  ]);
}
