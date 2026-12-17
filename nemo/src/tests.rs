#[cfg(test)]
mod test {
    use test_log::test;

    use axum::{
        self, Router,
        body::Body,
        extract::{Request, State},
        http::{self, StatusCode},
        response::{IntoResponse, Response},
    };
    use reqwest::{self, Client};
    use rstest::{fixture, rstest};
    use tokio::{self, task::JoinHandle};

    use crate::api::{load_string, output_predicates, reason};

    #[cfg_attr(miri, ignore)]
    #[test(tokio::test)]
    #[rstest]
    // run some program with the new endpoint
    async fn test_sparql_endpoint(#[future] spawn_sparql_endpoint: JoinHandle<()>) {
        let _port = spawn_sparql_endpoint.await;
        let program =
r###"

% Prefixes help to abbreviate long identifiers or URLs:
@prefix wd: <http://www.wikidata.org/entity/> .

% Parameters can be used for fixed terms throughout the program
@parameter $personId1 = wd:Q7259 . % Ada Lovelace
@parameter $personId2 = wd:Q14045 . % Moby

% Import predicate "wdParent" (father or mother) through SPARQL:
@import wdParent :- sparql{
  endpoint = <http://127.0.0.1:3000/query.wikidata.org/sparql>,
  query = """
    PREFIX wdt: <http://www.wikidata.org/prop/direct/>
    SELECT ?child ?parent WHERE { ?child (wdt:P22|wdt:P25) ?parent }
  """
} .
% Import predicate "wdLabel" (English label) through SPARQL:
@import wdLabel :- sparql{
  endpoint = <http://127.0.0.1:3000/query.wikidata.org/sparql>,
  query="""
    PREFIX wikibase: <http://wikiba.se/ontology#>
    SELECT ?qid ?qidLabel WHERE {
      SERVICE wikibase:label {
        <http://127.0.0.1:3000/www.bigdata.com/rdf#serviceParam> wikibase:language "mul,en" } }
  """
} .

% Find relevant ancestors, starting from selected persons:
ancestor($personId1, ?parent) :- wdParent($personId1, ?parent) .
ancestor($personId2, ?parent) :- wdParent($personId2, ?parent) .
 ancestor(?person, ?ancestor) :- ancestor(?person, ?x), wdParent(?x, ?ancestor) .

% Find common ancestors, and determine their names:
ancestorOfBoth(?qid, ?name) :-
  ancestor($personId1, ?qid),
  ancestor($personId2, ?qid),
  wdLabel(?qid,?name) .

% That's a lot. Let's remove the ancestors that came before joint ancestors,
% so we retain only the most recent common ancestors: 
ancestorOfAncestorOfBoth(?parent) :- ancestorOfBoth(?child, _), wdParent(?child, ?parent) .
mostRecentAncestorOfBoth(?qid, ?name) :- ancestorOfBoth(?qid, ?name), ~ancestorOfAncestorOfBoth(?qid) .

% Select output predicates:
@output ancestorOfBoth .
@output mostRecentAncestorOfBoth .

"###
        .to_string();
        let mut engine = load_string(program).await.unwrap();
        reason(&mut engine).await.unwrap();
        let _results = output_predicates(&engine)
            .into_iter()
            .filter(|pred| pred.to_string().contains('i'))
            .collect::<Vec<_>>();
    }

    // Helper functions

    #[fixture]
    async fn spawn_sparql_endpoint() -> JoinHandle<()> {
        // hard coded for now
        let address = "127.0.0.1";
        let port = 3000u16;

        tokio::spawn(async move { sparql_endpoint(address, port).await })
    }

    fn validate_sparql(request: &Body) -> bool {
        // TODO: implement
        true
    }

    // runs a
    async fn sparql_endpoint(address: &str, port: u16) {
        let client = Client::new();
        let router = Router::new()
            .fallback(handle_sparql_request)
            .with_state(client);
        let listener = tokio::net::TcpListener::bind(format!("{address}:{port}")).await;
        log::warn!("spawning {listener:?}");
        axum::serve(listener.unwrap(), router).await.unwrap();
    }

    async fn handle_sparql_request(
        State(client): State<Client>,
        mut nemo_request: Request,
    ) -> impl IntoResponse {
        if validate_sparql(nemo_request.body()) {
            let mut resource_path = nemo_request
                .uri()
                .path_and_query()
                .unwrap()
                .as_str()
                .to_string();
            resource_path.insert_str(0, "https:/");
            nemo_request.headers_mut().remove(http::header::HOST);
            let resource_request = client
                .request(nemo_request.method().clone(), resource_path)
                .headers(nemo_request.headers().clone())
                .body(reqwest::Body::wrap_stream(
                    nemo_request.into_body().into_data_stream(),
                ));

            let resource_response = resource_request
                .send()
                .await
                .map_err(|_| StatusCode::BAD_GATEWAY)?;

            let mut nemo_response = Response::builder().status(resource_response.status());
            if let Some(headers) = nemo_response.headers_mut() {
                *headers = resource_response.headers().clone()
            }
            nemo_response
                .body(Body::from_stream(resource_response.bytes_stream()))
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
        } else {
            Err(StatusCode::BAD_REQUEST)
        }
    }
}
