[StagingDefinition = [Kind = "FastCopy"]]
section Section1;

// Reads one staging table straight from its Delta files. EnableFolding = false keeps the read away from the
// SQL analytics endpoint, which can lag behind a copy that finished seconds ago.
shared fnStage = (tableName as text) as table =>
let
  Source = Lakehouse.Contents([EnableFolding = false]),
  Workspace = Source{[workspaceId = "{{WORKSPACE_ID}}"]}[Data],
  House = Workspace{[lakehouseId = "{{LAKEHOUSE_ID}}"]}[Data],
  Stage = House{[Id = tableName, ItemKind = "Table"]}[Data]
in
  Stage;

// 2023-01-31, 31/01/2023, 2023/01/31 and 31-Jan-2023. Anything else becomes null, not an error.
shared fnDate = (value as nullable text) as nullable date =>
let
  Clean = Text.Trim(value ?? ""),
  Format =
    if Text.Length(Clean) = 11 then "dd-MMM-yyyy"
    else if Text.Contains(Clean, "/") and Text.PositionOf(Clean, "/") = 2 then "dd/MM/yyyy"
    else if Text.Contains(Clean, "/") then "yyyy/MM/dd"
    else "yyyy-MM-dd"
in
  try Date.FromText(Clean, [Format = Format, Culture = "en-GB"]) otherwise null;

// '£1,234.50', '$99' and ' 12.00 ' all become numbers.
shared fnMoney = (value as nullable text) as nullable number =>
  try Number.FromText(Text.Remove(Text.Trim(value ?? ""), {"£", "$", ",", " "}), "en-GB") otherwise null;

[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "clean_customers_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared clean_customers =
let
  Source = fnStage("stg_customers"),
  WithId = Table.SelectRows(Source, each Text.Trim([customer_id] ?? "") <> ""),
  EmailRank = Table.AddColumn(WithId, "email_rank", each if Text.Trim([email] ?? "") = "" then 1 else 0, Int64.Type),
  // Table.Buffer pins the sort order, so Table.Distinct keeps the row that has an email
  Sorted = Table.Buffer(Table.Sort(EmailRank, {{"customer_id", Order.Ascending}, {"email_rank", Order.Ascending}, {"signup_date", Order.Ascending}})),
  OnePerCustomer = Table.Distinct(Sorted, {"customer_id"}),
  Regions = [north = "North", #"n." = "North", south = "South", sth = "South", east = "East", #"e." = "East", west = "West", central = "Central", centre = "Central", midlands = "Central"],
  Shaped = Table.FromRecords(
    Table.TransformRows(OnePerCustomer, each [
      customer_id = Text.Trim([customer_id]),
      full_name = Text.Trim([first_name] ?? "") & " " & Text.Trim([last_name] ?? ""),
      email = Text.Lower(Text.Trim([email] ?? "")),
      city = Text.Trim([city] ?? ""),
      region = Record.FieldOrDefault(Regions, Text.Lower(Text.Trim([region] ?? "")), "Unknown"),
      segment = Text.Trim([segment] ?? ""),
      signup_date = fnDate([signup_date]),
      marketing_opt_in = List.Contains({"y", "yes"}, Text.Lower(Text.Trim([marketing_opt_in] ?? ""))),
      batch = [batch]
    ]),
    type table [customer_id = text, full_name = text, email = text, city = text, region = text, segment = text, signup_date = nullable date, marketing_opt_in = logical, batch = text]
  )
in
  Shaped;

[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "clean_products_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared clean_products =
let
  Source = fnStage("stg_products"),
  // a few products arrive without a category, so it is filled from others in the same subcategory
  Known = Table.Group(
    Table.SelectRows(Source, each Text.Trim([category] ?? "") <> ""),
    {"subcategory"}, {{"known_category", each List.Max([category]), type text}}
  ),
  Joined = Table.NestedJoin(Source, {"subcategory"}, Known, {"subcategory"}, "known", JoinKind.LeftOuter),
  Expanded = Table.ExpandTableColumn(Joined, "known", {"known_category"}),
  Shaped = Table.FromRecords(
    Table.TransformRows(Expanded, each [
      product_id = Text.Trim([product_id]),
      product_name = Text.Trim([product_name] ?? ""),
      category = if Text.Trim([category] ?? "") = "" then [known_category] else Text.Trim([category]),
      subcategory = Text.Trim([subcategory] ?? ""),
      brand = Text.Trim([brand] ?? ""),
      unit_cost = fnMoney([unit_cost]),
      list_price = fnMoney([list_price]),
      launch_date = fnDate([launch_date]),
      batch = [batch]
    ]),
    type table [product_id = text, product_name = text, category = nullable text, subcategory = text, brand = text, unit_cost = nullable number, list_price = nullable number, launch_date = nullable date, batch = text]
  )
in
  Shaped;

[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "clean_stores_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared clean_stores =
let
  Source = fnStage("stg_stores"),
  Shaped = Table.FromRecords(
    Table.TransformRows(Source, each [
      store_id = Text.Trim([store_id]),
      store_name = Text.Trim([store_name] ?? ""),
      channel = Text.Trim([channel] ?? ""),
      city = Text.Trim([city] ?? ""),
      region = Text.Trim([region] ?? ""),
      open_date = fnDate([open_date]),
      batch = [batch]
    ]),
    type table [store_id = text, store_name = text, channel = text, city = text, region = text, open_date = nullable date, batch = text]
  )
in
  Shaped;

[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "clean_orders_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared clean_orders =
let
  Source = fnStage("stg_orders"),
  OnePerOrder = Table.Distinct(Source, {"order_id"}),
  Shaped = Table.FromRecords(
    Table.TransformRows(OnePerOrder, each [
      order_id = Text.Trim([order_id]),
      order_date = fnDate([order_date]),
      customer_id = Text.Trim([customer_id] ?? ""),
      store_id = Text.Trim([store_id] ?? ""),
      channel = Text.Proper(Text.Trim([channel] ?? "")),
      payment_method = Text.Trim([payment_method] ?? ""),
      order_status = Text.Trim([order_status] ?? ""),
      shipping_fee = fnMoney([shipping_fee]),
      batch = [batch]
    ]),
    type table [order_id = text, order_date = nullable date, customer_id = text, store_id = text, channel = text, payment_method = text, order_status = text, shipping_fee = nullable number, batch = text]
  )
in
  Shaped;

[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "clean_order_lines_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared clean_order_lines =
let
  Source = fnStage("stg_order_lines"),
  Shaped = Table.FromRecords(
    Table.TransformRows(Source, each [
      order_id = Text.Trim([order_id]),
      line_number = Int64.From(fnMoney([line_number])),
      product_id = Text.Trim([product_id] ?? ""),
      quantity = Int64.From(fnMoney([quantity])),
      unit_price = fnMoney([unit_price]),
      discount_pct = fnMoney([discount_pct]) ?? 0,
      batch = [batch]
    ]),
    type table [order_id = text, line_number = nullable Int64.Type, product_id = text, quantity = nullable Int64.Type, unit_price = nullable number, discount_pct = number, batch = text]
  ),
  PositiveOnly = Table.SelectRows(Shaped, each [quantity] <> null and [quantity] > 0),
  OnePerLine = Table.Distinct(PositiveOnly, {"order_id", "line_number"})
in
  OnePerLine;

{{DESTINATIONS}}
