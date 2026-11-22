/** Error codes from docs/PLAN.md ("Wire protocol"). Changing this table needs an ADR. */
export const ErrorCode = {
  NONE: 0,
  UNKNOWN_TOPIC_OR_PARTITION: 1,
  NOT_LEADER_OR_FOLLOWER: 2,
  OFFSET_OUT_OF_RANGE: 3,
  CORRUPT_MESSAGE: 4,
  NOT_ENOUGH_REPLICAS: 5,
  REQUEST_TIMED_OUT: 6,
  NOT_CONTROLLER: 7,
  STALE_CONTROLLER_EPOCH: 8,
  FENCED_LEADER_EPOCH: 9,
  NOT_COORDINATOR: 10,
  ILLEGAL_GENERATION: 11,
  UNKNOWN_MEMBER_ID: 12,
  REBALANCE_IN_PROGRESS: 13,
  TOPIC_ALREADY_EXISTS: 14,
  INVALID_REQUEST: 15,
  OUT_OF_ORDER_SEQUENCE: 16,
} as const;
export type ErrorCode = (typeof ErrorCode)[keyof typeof ErrorCode];

const RETRIABLE = new Set<number>([
  ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
  ErrorCode.NOT_LEADER_OR_FOLLOWER,
  ErrorCode.NOT_ENOUGH_REPLICAS,
  ErrorCode.REQUEST_TIMED_OUT,
  ErrorCode.NOT_CONTROLLER,
  ErrorCode.FENCED_LEADER_EPOCH,
  ErrorCode.NOT_COORDINATOR,
]);

const NAMES = Object.fromEntries(Object.entries(ErrorCode).map(([name, code]) => [code, name])) as Record<
  number,
  string
>;

export function errorCodeName(code: number): string {
  return NAMES[code] ?? `UNKNOWN_ERROR_${code}`;
}

/** Whether a client should refresh what it needs and retry (the "Retriable" column). */
export function isRetriable(code: number): boolean {
  return RETRIABLE.has(code);
}

/** An error carrying a protocol error code, thrown by clients and mapped to responses by brokers. */
export class ProtocolError extends Error {
  constructor(
    readonly code: ErrorCode,
    message?: string,
  ) {
    super(message ? `${errorCodeName(code)}: ${message}` : errorCodeName(code));
    this.name = 'ProtocolError';
  }

  get retriable(): boolean {
    return isRetriable(this.code);
  }
}
