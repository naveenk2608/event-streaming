/** A fetch below the log start offset or past the log end offset. Maps to OFFSET_OUT_OF_RANGE. */
export class OffsetOutOfRangeError extends Error {
  constructor(
    readonly requested: number,
    readonly logStartOffset: number,
    readonly logEndOffset: number,
  ) {
    super(`Offset ${requested} is outside the log range [${logStartOffset}, ${logEndOffset}]`);
    this.name = 'OffsetOutOfRangeError';
  }
}

/** A follower batch whose baseOffset does not continue the log exactly. */
export class NonContiguousAppendError extends Error {
  constructor(
    readonly expected: number,
    readonly actual: number,
  ) {
    super(`Batch baseOffset ${actual} does not continue the log at ${expected}`);
    this.name = 'NonContiguousAppendError';
  }
}

/** The log was used after close(). */
export class LogClosedError extends Error {
  constructor(what: string) {
    super(`${what} is closed`);
    this.name = 'LogClosedError';
  }
}
