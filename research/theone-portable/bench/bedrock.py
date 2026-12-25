"""Pure Amazon Bedrock Converse adapter. Read a JSON line, return one JSON receipt."""
import json
import sys
import boto3
from botocore.config import Config

MODEL = 'us.amazon.nova-2-lite-v1:0'
REGION = 'us-east-1'

def infer(client, system, payload):
    result = client.converse(
        modelId=MODEL, system=[{'text':system}],
        messages=[{'role':'user','content':[{'text':json.dumps(payload, ensure_ascii=False, separators=(',',':'))}]}],
        inferenceConfig={'maxTokens':384, 'temperature':0.0})
    usage = result['usage']
    return {'text': ''.join(c.get('text','') for c in result['output']['message']['content']),
            'input':usage['inputTokens'], 'output':usage['outputTokens'],
            'serviceMs':result['metrics']['latencyMs'], 'stop':result['stopReason']}

if __name__ == '__main__':
    client = boto3.client('bedrock-runtime', region_name=REGION,
                          config=Config(retries={'total_max_attempts':1}, read_timeout=25))
    for line in sys.stdin:
        request = json.loads(line)
        receipt = infer(client, request['system'], request['payload'])
        print(json.dumps(receipt, ensure_ascii=False), flush=True)
