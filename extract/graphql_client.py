"""GraphQL version of the source client. It yields the same (cursor, body) pages as the REST
client, so run_extract.py and everything after Bronze stay unchanged. Payments only."""
from extract.client import ApiError, CreditApiClient

# GraphQL names are camelCase; the Bronze files keep the REST names (snake_case).
FIELDS = {"paymentId": "payment_id", "accountId": "account_id", "statementId": "statement_id",
          "eventType": "event_type", "amount": "amount", "currency": "currency", "method": "method",
          "status": "status", "reversalOf": "reversal_of", "attempt": "attempt",
          "eventTs": "event_ts", "updatedAt": "updated_at"}

QUERY = """
query Payments($since: String, $first: Int!, $after: String) {
  payments(updatedSince: $since, first: $first, after: $after) {
    apiVersion
    pageInfo { hasNext endCursor }
    data { %s }
  }
}""" % " ".join(FIELDS)


class GraphQLCreditApiClient(CreditApiClient):
    def pages(self, resource, updated_since=None, first=5000):
        """Yield (request_cursor, response) for every page, following endCursor."""
        if resource != "payments":
            raise ApiError("the GraphQL source serves payments only; use --resources payments")
        after = None
        while True:
            variables = {"since": updated_since if after is None else None, "first": first, "after": after}
            reply = self._get("/graphql", {}, body={"query": QUERY, "variables": variables})
            if reply.get("errors"):                    # GraphQL reports problems with HTTP 200
                raise ApiError(f"GraphQL error: {reply['errors'][0].get('message')}")
            page = reply["data"]["payments"]
            body = {"data": [{snake: row[camel] for camel, snake in FIELDS.items()} for row in page["data"]],
                    "page_info": {"has_next": page["pageInfo"]["hasNext"],
                                  "end_cursor": page["pageInfo"]["endCursor"]},
                    "api_version": page["apiVersion"]}
            yield after, body
            if not body["page_info"]["has_next"]:
                return
            after = body["page_info"]["end_cursor"]