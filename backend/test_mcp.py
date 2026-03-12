import asyncio
import httpx
import sys
import json
import argparse

async def test_mcp_service(mcp_token, query, base_url="http://localhost:8001"):
    """
    Test the MCP service JSON-RPC endpoint by calling tools/list and then tools/call.
    """
    mcp_endpoint = f"{base_url}/api/rag/mcp/{mcp_token}"
    print(f"Testing MCP Service at: {mcp_endpoint}")
    print("-" * 50)
    
    async with httpx.AsyncClient(timeout=30.0) as client:
        # 1. Test tools/list
        print("\n1. Listing available tools (tools/list)...")
        list_req = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list",
            "params": {}
        }
        
        try:
            resp = await client.post(mcp_endpoint, json=list_req)
            resp.raise_for_status()
            data = resp.json()
            tools = data.get("tools", [])
            print(f"Found {len(tools)} tools:")
            for tool in tools:
                print(f"  - {tool.get('name')}: {tool.get('description')}")
        except Exception as e:
            print(f"Error listing tools: {e}")
            return

        # 2. Test tools/call (search_knowledge_base)
        print(f"\n2. Calling 'search_knowledge_base' with query: '{query}'...")
        call_req = {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "search_knowledge_base",
                "arguments": {
                    "query": query,
                    "top_k": 3
                }
            }
        }
        
        try:
            resp = await client.post(mcp_endpoint, json=call_req)
            resp.raise_for_status()
            data = resp.json()
            
            if "error" in data:
                print(f"🚨 MCP Error Response:\n{json.dumps(data['error'], indent=2, ensure_ascii=False)}")
                return
                
            content_blocks = data.get("content", [])
            is_error = data.get("isError", False)
            
            print(f"\n{'❌' if is_error else '✅'} MCP Call Result (isError={is_error}):")
            for block in content_blocks:
                if block.get("type") == "text":
                    print("\n--- Result Text ---")
                    print(block.get("text"))
                    print("-------------------")
                else:
                    print(f"Unknown block type: {block}")
                    
        except Exception as e:
            print(f"Error calling tool: {e}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Test RAG MCP Service")
    parser.add_argument("token", help="The secret MCP service token (from the web UI)")
    parser.add_argument("--query", "-q", default="请概括主要文档内容", help="The search query to test")
    parser.add_argument("--url", "-u", default="http://localhost:8001", help="Base URL of the data2ontology backend")
    
    args = parser.parse_args()
    
    asyncio.run(test_mcp_service(args.token, args.query, args.url))
