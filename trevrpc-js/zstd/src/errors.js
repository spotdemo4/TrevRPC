// libzstd's error codes. The module is built without libzstd's error strings, which would add to
// its size, so the names come from zstd_errors.h here.

/** The names of ZSTD_ErrorCode values, without their `ZSTD_error_` prefix. */
const ErrorNames = new Map([
  [1, "GENERIC"],
  [10, "prefix_unknown"],
  [12, "version_unsupported"],
  [14, "frameParameter_unsupported"],
  [16, "frameParameter_windowTooLarge"],
  [20, "corruption_detected"],
  [22, "checksum_wrong"],
  [24, "literals_headerWrong"],
  [30, "dictionary_corrupted"],
  [32, "dictionary_wrong"],
  [34, "dictionaryCreation_failed"],
  [40, "parameter_unsupported"],
  [41, "parameter_combination_unsupported"],
  [42, "parameter_outOfBound"],
  [44, "tableLog_tooLarge"],
  [46, "maxSymbolValue_tooLarge"],
  [48, "maxSymbolValue_tooSmall"],
  [49, "cannotProduce_uncompressedBlock"],
  [50, "stabilityCondition_notRespected"],
  [60, "stage_wrong"],
  [62, "init_missing"],
  [64, "memory_allocation"],
  [66, "workSpace_tooSmall"],
  [70, "dstSize_tooSmall"],
  [72, "srcSize_wrong"],
  [74, "dstBuffer_null"],
  [80, "noForwardProgress_destFull"],
  [82, "noForwardProgress_inputEmpty"],
]);

/** A failure of libzstd, or of this package on libzstd's terms; `code` names it. */
export class ZstdError extends Error {
  /**
   * @param {string} code libzstd's name for the error, such as "corruption_detected"
   * @param {string} message what failed
   */
  constructor(code, message) {
    super(`zstd: ${message} (${code})`);
    this.name = "ZstdError";
    this.code = code;
  }
}

/** The ZstdError of a negated ZSTD_ErrorCode that an export returned. */
export function errorOf(result, message) {
  return new ZstdError(ErrorNames.get(-result) ?? "GENERIC", message);
}
