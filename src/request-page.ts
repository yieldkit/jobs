import type { PgConfigError } from '@yieldkit/pg';
import type { SqlError } from 'effect/sql';

import { Effect, Schema } from 'effect';
import { SqlClient } from 'effect/sql';

import type { JobsStorageOptions } from './storage-options.ts';

import { InvalidRequestCursor } from './errors.ts';
import {
  isPostgresText,
  MICROS_PER_DAY,
  pageLimit,
  RunTimestampMicros,
  StrictUtf8FromBase64Url,
} from './ledger-page.ts';
import { isUuidString, JobRequestRecord } from './requests.ts';
import { resolveStorage } from './storage-options.ts';

/**
 * Bounds an oldest-first page of requests with an execution ID and no terminal outcome.
 */
export type JobRequestsPageQuery = {
  /**
   * Registered job names to include. Names PostgreSQL cannot store are ignored.
   */
  readonly jobs: ReadonlyArray<string>;

  /**
   * Exclusive lower bound on the request timestamp.
   */
  readonly requestedAfter: Date;

  /**
   * Inclusive upper bound on the request timestamp. Invalid or reversed bounds return no rows.
   */
  readonly requestedThrough: Date;

  /**
   * Maximum rows to return. Truncated to a whole number. Non-positive or non-finite values return
   * an empty page.
   */
  readonly limit: number;

  /**
   * Opaque continuation from a page with the same job names and time window.
   */
  readonly cursor?: string | undefined;
};

/**
 * One page of unfinished requests and its continuation.
 */
export type JobRequestsPage = {
  /**
   * Requests ordered by increasing request timestamp and UUID.
   */
  readonly requests: ReadonlyArray<JobRequestRecord>;

  /**
   * Continuation token, or `null` when there are no additional rows.
   */
  readonly nextCursor: string | null;
};

/**
 * Lossless database ordering columns for a request page continuation.
 */
const RequestCursor = StrictUtf8FromBase64Url.pipe(
  Schema.decodeTo(
    Schema.fromJsonString(
      Schema.Struct({
        /**
         * Request timestamp in microseconds since the PostgreSQL epoch.
         */
        requestedAtMicros: RunTimestampMicros,

        /**
         * Canonical UUID of the last returned request.
         */
        id: Schema.String.check(Schema.makeFilter(isUuidString)),
      }),
    ),
  ),
);

/**
 * A request row with the timestamp precision that JavaScript Date cannot represent.
 */
const RequestPageRow = Schema.Struct({
  ...JobRequestRecord.fields,
  /**
   * Exact request timestamp in microseconds since the PostgreSQL epoch.
   */
  requestedAtMicros: RunTimestampMicros,
});

/**
 * Reads one page of unfinished requests with an execution ID, including requests workers have
 * picked up. Use the same storage options as migrations and the same filters for each page. An
 * invalid cursor fails with `InvalidRequestCursor`. Invalid time bounds and empty scans return no
 * rows. Uses the existing tables without issuing DDL.
 */
export const pageUnfinishedRequests = Effect.fn('JobStorage.pageUnfinishedRequests')(function* (
  query: JobRequestsPageQuery,
  options?: JobsStorageOptions,
): Effect.fn.Return<
  JobRequestsPage,
  InvalidRequestCursor | PgConfigError | SqlError.SqlError,
  SqlClient.SqlClient
> {
  const { requestsTable } = yield* resolveStorage(options);
  const after = yield* decodeCursor(query.cursor);
  const limit = pageLimit(query.limit);
  const jobs = query.jobs.filter(isPostgresText);
  const start = query.requestedAfter.getTime();
  const end = query.requestedThrough.getTime();
  const validWindow = end > start;
  if (limit === 0 || jobs.length === 0 || !validWindow) {
    return { requests: [], nextCursor: null };
  }

  const sql = (yield* SqlClient.SqlClient).withoutTransforms();
  const rows = yield* sql`
    SELECT id::text AS id, job, params, force, execution_id AS "executionId",
           requested_at AS "requestedAt", picked_at AS "pickedAt", finished_at AS "finishedAt",
           run_key AS "runKey", outcome,
           trunc((EXTRACT(EPOCH FROM requested_at) -
                  EXTRACT(EPOCH FROM TIMESTAMPTZ '2000-01-01 00:00:00+00')) * 1000000)::text
             AS "requestedAtMicros"
    FROM ${sql(requestsTable)}
    WHERE finished_at IS NULL
      AND execution_id IS NOT NULL
      AND job IN ${sql.in(jobs)}
      AND requested_at > ${query.requestedAfter.toISOString()}::timestamptz
      AND requested_at <= ${query.requestedThrough.toISOString()}::timestamptz
      AND ${pageBoundary(sql, after)}
    ORDER BY requested_at, id
    LIMIT ${limit + 1}
  `;
  const decoded = yield* Schema.decodeUnknownEffect(Schema.Array(RequestPageRow))(rows).pipe(
    Effect.orDie,
  );
  return makePage(decoded, limit);
});

/**
 * Decodes a continuation before hitting the database.
 */
const decodeCursor = (
  cursor: string | undefined,
): Effect.Effect<typeof RequestCursor.Type | undefined, InvalidRequestCursor> => {
  if (cursor === undefined) {
    return Effect.undefined;
  }

  return Schema.decodeEffect(RequestCursor)(cursor).pipe(
    Effect.mapError(
      () => new InvalidRequestCursor({ message: 'Invalid unfinished request cursor' }),
    ),
  );
};

/**
 * Uses exact day and sub-day offsets while leaving the indexed timestamp column bare.
 */
const pageBoundary = (sql: SqlClient.SqlClient, after: typeof RequestCursor.Type | undefined) => {
  if (after === undefined) {
    return sql`TRUE`;
  }

  const days = Number(after.requestedAtMicros / MICROS_PER_DAY);
  const micros = Number(after.requestedAtMicros % MICROS_PER_DAY);
  return sql`
    (requested_at, id) >
    ((DATE '2000-01-01' + ${days}::int + ${micros}::double precision * INTERVAL '1 microsecond')
      AT TIME ZONE 'UTC', ${after.id}::uuid)
  `;
};

/**
 * Returns the requested rows and encodes the last visible row when another row exists.
 */
const makePage = (
  rows: ReadonlyArray<typeof RequestPageRow.Type>,
  limit: number,
): JobRequestsPage => {
  const requests = rows.slice(0, limit).map(({ requestedAtMicros, ...request }) => request);
  const last = rows[limit - 1];
  if (rows.length <= limit || last === undefined) {
    return { requests, nextCursor: null };
  }

  return {
    requests,
    nextCursor: Schema.encodeSync(RequestCursor)({
      requestedAtMicros: last.requestedAtMicros,
      id: last.id,
    }),
  };
};
