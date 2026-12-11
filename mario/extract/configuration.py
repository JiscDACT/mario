class Configuration:
    """
    Configuration for a data extractor. This can include:
    * A connection string: an ODBC connection string for SQL extract
    * A view name: A view as the base for the SQL code (H+, TDSA only)
    * A hook: An object or function used to access data, e.g. S3
    * A file path: A data file to load as the source of data, e.g. data.csv
    * A QueryBuilder class: instantiate and use to deliver a SQL query
    * A query executor: runs the SQL (see mario.extract.query_execution.QueryExecutor). By
      default one is chosen from the hook or the connection string
    * coerce_errors: by default, extraction fails if a value cannot be converted to the type
      declared in the metadata. Set to True to convert such values to nulls instead (a
      warning is logged with the number of values affected per column).
    """

    def __init__(self,
                 connection_string: str | None = None,
                 api_url: str | None = None,
                 hook=None,
                 view: str | None = None,
                 schema: str | None = None,
                 file_path: str | None = None,
                 query_builder=None,
                 user: str | None = None,
                 query_format=None,
                 coerce_errors: bool = False,
                 query_executor=None
                 ):
        self.connection_string = connection_string
        self.api_url = api_url
        self.hook = hook
        self.view = view
        self.schema = schema
        self.file_path = file_path
        self.query_builder = query_builder
        self.user = user
        self.query_format = query_format
        self.coerce_errors = coerce_errors
        self.query_executor = query_executor