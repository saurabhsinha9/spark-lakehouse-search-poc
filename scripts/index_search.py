#!/usr/bin/env python3
"""Publish Spark-produced JSON lines into a local development search server.
No third-party Python dependencies. Use --engine opensearch or --engine solr.
"""
import argparse
import json
import pathlib
import urllib.error
import urllib.parse
import urllib.request


def request(url, method='GET', body=None, content_type='application/json'):
    data = body.encode('utf-8') if isinstance(body, str) else body
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header('Content-Type', content_type)
    try:
        with urllib.request.urlopen(req, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        raise RuntimeError(f'{method} {url}: HTTP {error.code}: {error.read().decode("utf-8")[:500]}') from error


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--engine', choices=['opensearch', 'solr'], required=True)
    parser.add_argument('--base', default='.')
    args = parser.parse_args()
    parts = sorted((pathlib.Path(args.base) / 'out/search-docs').glob('part-*.json'))
    if not parts:
        parser.error('Missing Spark output. Run the Spark job first.')
    docs = [json.loads(line) for part in parts for line in part.read_text().splitlines() if line.strip()]
    if not docs:
        parser.error('No search documents found.')
    if args.engine == 'opensearch':
        url = 'http://localhost:9200'
        mapping = {'mappings': {'properties': {
            'id': {'type': 'keyword'}, 'customer_id': {'type': 'keyword'},
            'customer_name': {'type': 'text'}, 'city': {'type': 'keyword'},
            'product': {'type': 'text'}, 'quantity': {'type': 'integer'},
            'amount': {'type': 'double'}, 'order_date': {'type': 'date'}
        }}}
        # Delete only this throwaway demo index, making re-runs deterministic.
        try:
            request(url + '/orders-poc', 'DELETE')
        except RuntimeError as exc:
            if 'HTTP 404' not in str(exc):
                raise
        request(url + '/orders-poc', 'PUT', json.dumps(mapping))
        lines = []
        for doc in docs:
            lines.extend([json.dumps({'index': {'_index': 'orders-poc', '_id': doc['id']}}), json.dumps(doc)])
        result = request(url + '/_bulk?refresh=true', 'POST', '\n'.join(lines) + '\n', 'application/x-ndjson')
        if result.get('errors'):
            raise RuntimeError('OpenSearch bulk indexing partially failed: ' + str(result.get('items'))[:1000])
        query = {'query': {'match': {'product': 'Laptop'}}}
        result = request(url + '/orders-poc/_search', 'POST', json.dumps(query))
        print(json.dumps({'total_hits': result['hits']['total'], 'hits': [h['_source'] for h in result['hits']['hits']]}, indent=2))
    else:
        url = 'http://localhost:8983/solr/orders'
        # Solr's pre-created _default configset uses schemaless fields. Set explicit
        # field names for text search to avoid dynamic-field type ambiguity.
        payload = []
        for doc in docs:
            payload.append({'id': doc['id'], 'customer_id_s': doc['customer_id'],
                'customer_name_t': doc['customer_name'], 'city_s': doc['city'],
                'product_t': doc['product'], 'quantity_i': doc['quantity'],
                'amount_d': doc['amount'], 'order_date_s': doc['order_date']})
        result = request(url + '/update?commit=true', 'POST', json.dumps(payload))
        if result.get('responseHeader', {}).get('status') != 0:
            raise RuntimeError('Solr update failed: ' + str(result))
        q = urllib.parse.urlencode({'q': 'product_t:Laptop', 'wt': 'json'})
        result = request(url + '/select?' + q)
        print(json.dumps(result['response'], indent=2))


if __name__ == '__main__':
    main()
