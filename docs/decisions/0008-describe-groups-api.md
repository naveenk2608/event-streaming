# 0008: DescribeGroups (17) for the admin API

- Date: 2026-12-23
- Status: Accepted

## Context

The admin API's `GET /groups` returns each group's state, generation and members (PLAN.md, "Admin API"). That state lives only in the group coordinator's memory on the active controller, and no API in the wire protocol table exposed it. PostgreSQL knows which groups have committed offsets, but not who is in them.

## Decision

- Add DescribeGroups (17), a JSON control-plane API sent to the coordinator (today the controller). The request carries `groupIds`, or null for every group.
- The coordinator answers from memory, and adds every group that has committed offsets in `consumer_offsets` but no live members as `Empty` at generation 0. After a coordinator failover that is how every group looks until its members rejoin.
- A broker that is not the coordinator answers NOT_COORDINATOR, which the admin client already retries.

## Consequences

- No change to the record batch format, frame layout, error codes or schema; one row added to the API table.
- If groups are spread across brokers later (a stretch goal), the admin API will need to ask every coordinator, because DescribeGroups with null only covers the groups one coordinator owns.
