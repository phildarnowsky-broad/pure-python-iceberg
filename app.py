from ariadne import ObjectType, graphql_sync, make_executable_schema, load_schema_from_path, convert_kwargs_to_snake_case, snake_case_fallback_resolvers, gql
from ariadne.explorer import ExplorerGraphiQL
from flask import Flask, jsonify, request
import polars as pl

ICEBERG_METADATA_FILENAME = "00078-88127627-f48f-4e36-825d-0c575e94cb08.metadata.json"

type_defs = gql(load_schema_from_path("schema.graphql"))
query = ObjectType("Query")
db = pl.scan_iceberg(f"./iceberg_warehouse/default.db/long_reads/metadata/{ICEBERG_METADATA_FILENAME}")

@convert_kwargs_to_snake_case
@query.field("region")
def region_resolver(obj, info, chrom, start_pos, end_pos):
    db_variants = db.filter(pl.col("pos").is_between(int(start_pos), int(end_pos)))
    print(db_variants.count().collect())
    return {
        "success": True,
        "variants": db_variants.collect().to_dicts()
    }

schema = make_executable_schema(type_defs, query, snake_case_fallback_resolvers)
# query.set_field("region", region_resolver)

app = Flask(__name__)

# Retrieve HTML for the GraphiQL.
# If explorer implements logic dependant on current request,
# change the html(None) call to the html(request)
# and move this line to the graphql_explorer function.
explorer_html = ExplorerGraphiQL().html(None)


@app.route("/graphql", methods=["GET"])
def graphql_explorer():
    # On GET request serve the GraphQL explorer.
    # You don't have to provide the explorer if you don't want to
    # but keep on mind this will not prohibit clients from
    # exploring your API using desktop GraphQL explorer app.
    return explorer_html, 200


@app.route("/graphql", methods=["POST"])
def graphql_server():
    # GraphQL queries are always sent as POST
    data = request.get_json()

    # Note: Passing the request to the context is optional.
    # In Flask, the current request is always accessible as flask.request
    success, result = graphql_sync(
        schema,
        data,
        context_value={"request": request},
        debug=app.debug
    )

    status_code = 200 if success else 400
    return jsonify(result), status_code


if __name__ == "__main__":
    app.run(debug=True)
