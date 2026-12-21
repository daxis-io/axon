// A handler promise settling is not a successful scan or response delivery.
export async function observeSettlement(invoke, emit) {
  let result;
  try {
    result = await invoke();
  } catch (error) {
    await emit("leaf-terminal", {settlement:"exception", error_name:error?.name ?? "unknown"});
    throw error;
  }
  if (!(result instanceof Response)) {
    await emit("leaf-terminal", {settlement:"other_return", value_type:typeof result});
    return result;
  }
  const media = result.headers.get("content-type")?.split(";",1)[0].trim().toLowerCase();
  // Record the returned Response without reading or waiting on its body.
  // The media type is an advertisement, not a parse or a V1 success verdict.
  const advertised_body = !media ? "unspecified" : media==="application/json" || media.endsWith("+json") ? "json" : "non_json";
  await emit("leaf-terminal", {settlement:"normal_return", status:result.status, advertised_body});
  return result;
}
