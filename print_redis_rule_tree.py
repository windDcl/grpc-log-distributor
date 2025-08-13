import redis
import json

# 配置Redis连接参数
REDIS_HOST = 'localhost'
REDIS_PORT = 6379

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

def print_tree(node_key, indent=0):
    node_data = r.hget(node_key, "data")
    if node_data:
        node = json.loads(node_data)
        prefix = "  " * indent
        desc = f"{node.get('field', '')}{node.get('op', '')}{node.get('value', '')}"
        print(f"{prefix}{desc} (isLeaf={node.get('isLeaf', False)})")
        if node.get('isLeaf', False):
            rules = r.smembers(node_key + ":rules")
            print(f"{prefix}  RULES: {rules}")
    children = r.smembers(node_key + ":children")
    for child in children:
        print_tree(f"{node_key}:{child}", indent+1)

if __name__ == "__main__":
    print("打印Redis中的规则树结构：\n")
    print_tree("tree:root") 