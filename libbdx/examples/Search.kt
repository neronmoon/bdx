// Search through a node on this computer: bdx-node data --limit 0 --mirror https://bdx.balc.one/net --http 6910
//   kotlinc Search.kt -include-runtime -d search.jar && java -jar search.jar big buck bunny
// On Android use the HTTP client and the JSON library that the application already has.
import java.io.File
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse.BodyHandlers

fun main(args: Array<String>) {
    val at = System.getenv("BDX_AT") ?: "http://127.0.0.1:6910"
    val token = (System.getenv("BDX_TOKEN") ?: File("data/http.token").readText()).trim()
    val q = URLEncoder.encode(args.joinToString(" "), "UTF-8")
    // a torrent a line in JSON, then a line with "done"; the fields are those of docs/search-api.md
    val r = HttpClient.newHttpClient().send(
        HttpRequest.newBuilder(URI("$at/search?q=$q&limit=20&adult=0")).header("Authorization", "Bearer $token").build(), BodyHandlers.ofLines())
    if (r.statusCode() != 200) error(r.body().toList().joinToString("\n"))
    r.body().forEach(::println)
}
