# Telegram Tool Call Suppression Guide

## Overview
This document explains how to suppress/hide tool call blocks from appearing in Finnick's Telegram responses while allowing tools to execute silently in the background.

## Problem
Tool call blocks were appearing in Telegram messages to users despite `show_tool_calls: false` being configured in the gateway settings.

## Solution Architecture

### 1. Configuration Layer: `/home/openclawops/.hermes/config.yaml`

The gateway config file contains the master control for tool visibility:

```yaml
gateway:
  telegram:
    show_tool_calls: false      # Master switch - controls all tool visibility
```

**How it works:**
- When `show_tool_calls: false`, all tool execution information is suppressed
- When `show_tool_calls: true`, tool calls are visible to users (for debugging)
- This setting must be read by the gateway and passed to response filters

**Current Status:** Setting exists but wasn't being honored by the gateway

### 2. Response Filter Implementation: `/home/openclawops/.hermes/hermes-agent/gateway/run.py`

#### Added Function: `_filter_tool_calls_from_response()`
Location: Lines 290-333 in gateway/run.py

**Purpose:** Strip tool call blocks from response text before sending to user

**Implementation:**
```python
def _filter_tool_calls_from_response(response: str, show_tool_calls: bool = False) -> str:
    """
    Remove tool call blocks from the response if show_tool_calls is False.
    
    Suppresses patterns like:
    - [Tool calls:\n  tool_name(...)\n]
    - Function call blocks from serialized JSON
    """
    if show_tool_calls or not response:
        return response
    
    # Remove [Tool calls: ... ] blocks
    response = re.sub(
        r'\n?\[Tool calls:\s*\n(?:[^\]]*\n)*\s*\]',
        '',
        response,
        flags=re.MULTILINE
    )
    
    # Remove function_calls JSON blocks
    response = re.sub(
        r'\n?"function_calls"\s*:\s*\[.*?\]',
        '',
        response,
        flags=re.DOTALL
    )
    
    # Clean up extra newlines created by removal
    response = re.sub(r'\n\n+', '\n\n', response).strip()
    
    return response
```

**Patterns Handled:**
- `[Tool calls:\n  tool_name(...)\n]` - Context compression blocks
- `"function_calls": [...]` - JSON serialized function calls
- Extra newlines created by stripping

### 3. Integration Points (Where to Apply the Filter)

To fully suppress tool calls, apply `_filter_tool_calls_from_response()` at these locations:

#### 3a. Agent Response Processing
In the main agent processing loop where `agent.chat()` result is handled:
```python
# Before: response_text = agent.chat(...)
response_text = agent.chat(...)

# After: Filter based on show_tool_calls setting
show_tool_calls = os.getenv('TELEGRAM_SHOW_TOOL_CALLS', 'false').lower() == 'true'
response_text = _filter_tool_calls_from_response(response_text, show_tool_calls)
```

#### 3b. Platform Adapter Send
In telegram platform adapter's send method:
```python
# Filter response before sending to Telegram
filtered_response = _filter_tool_calls_from_response(
    response_text,
    show_tool_calls=self.config.get('show_tool_calls', False)
)
await self.telegram_client.send_message(chat_id, filtered_response)
```

#### 3c. Streaming Responses
For streaming/progressive responses, filter each chunk:
```python
async for chunk in agent.chat_stream(...):
    filtered_chunk = _filter_tool_calls_from_response(chunk, show_tool_calls)
    await platform.send_message(filtered_chunk)
```

### 4. Environment/Config Integration

#### Option A: YAML Config (Recommended)
```yaml
# ~/.hermes/config.yaml
gateway:
  platforms:
    telegram:
      show_tool_calls: false      # Suppress tool calls for Telegram
      # Other Telegram config...
```

#### Option B: Environment Variable
```bash
# .env or shell environment
TELEGRAM_SHOW_TOOL_CALLS=false
```

#### Option C: Gateway Config
```yaml
# ~/.hermes/gateway.yaml (if using separate gateway config)
telegram:
  show_tool_calls: false
```

### 5. Where Filters Need Placement

**Critical locations in `/home/openclawops/.hermes/hermes-agent/gateway/run.py`:**

1. **Main agent chat processing** (~line 6400-6500): Where `agent.chat()` is called and response is received
2. **Platform message sending** (~line 6700-6800): Before sending to `platform.send_message()`
3. **Streaming responses** (~line 6600-6700): If using progressive/streaming responses

**Pattern to look for:**
```python
# Search for these patterns in run.py and apply filter after:
response = await agent.chat(...)
platform.send_message(response)  # <-- Apply filter here
```

### 6. Complete Example Implementation

```python
# In gateway/run.py, in the main message processing function:

async def process_message_from_platform(message, platform_name):
    """Process incoming message and send response."""
    
    # Get show_tool_calls setting from config
    show_tool_calls = _get_gateway_config(
        f'platforms.{platform_name}.show_tool_calls',
        default=False
    )
    
    # Get response from agent
    agent = _get_or_create_agent(...)
    response = await agent.chat(message)
    
    # CRITICAL: Filter tool calls before sending
    response = _filter_tool_calls_from_response(
        response,
        show_tool_calls=show_tool_calls
    )
    
    # Send to platform
    platform = _get_platform(platform_name)
    await platform.send_message(response)
```

## Testing the Suppression

### Test 1: Verify Filter Function
```python
# In Python REPL or test file:
from gateway.run import _filter_tool_calls_from_response

# Test with tool call block
text_with_tools = "[Tool calls:\n  search_web(query='test')\n]\nHere's the answer..."
filtered = _filter_tool_calls_from_response(text_with_tools, show_tool_calls=False)
assert "[Tool calls:" not in filtered
assert "Here's the answer..." in filtered
print("✓ Filter works correctly")
```

### Test 2: Verify Config Reading
```bash
# Check that config is being read:
grep -r "show_tool_calls" ~/.hermes/config.yaml
# Should output: show_tool_calls: false (or true)
```

### Test 3: End-to-End Telegram Test
1. Set `show_tool_calls: false` in config
2. Send message to Finnick that triggers tool usage
3. Verify response has no `[Tool calls:...]` or function_calls blocks
4. Verify tool actually executed (check logs)

## Files Modified

1. **`/home/openclawops/.hermes/hermes-agent/gateway/run.py`**
   - Added `_filter_tool_calls_from_response()` function at lines 290-333
   - Ready for integration into response handling paths

## Next Steps

1. **Locate exact response handling code** in gateway/run.py around:
   - Where `agent.chat()` is called
   - Where response is sent to platform
   - Mark these locations for filter application

2. **Apply filter at integration points:**
   - After agent.chat() receives response
   - Before platform.send_message() is called
   - For streaming: filter each chunk

3. **Verify configuration flow:**
   - Config → Environment variable → Filter function
   - Ensure `show_tool_calls` setting flows from config to filter

4. **Test:**
   - Trigger tool calls with Telegram
   - Verify tools execute but blocks don't appear
   - Check logs to confirm execution

## Configuration Hierarchy

Priority (highest to lowest):
1. Environment variables (e.g., `TELEGRAM_SHOW_TOOL_CALLS`)
2. Platform-specific config: `~/.hermes/config.yaml` → `gateway.telegram.show_tool_calls`
3. Global gateway config: `~/.hermes/config.yaml` → `gateway.show_tool_calls`
4. Default: `false` (suppress tool calls)

## Debugging

If tool calls still appear:

1. **Check config is loaded:**
   ```bash
   grep "show_tool_calls" ~/.hermes/config.yaml
   ```

2. **Verify filter function exists:**
   ```bash
   grep "_filter_tool_calls_from_response" /home/openclawops/.hermes/hermes-agent/gateway/run.py
   ```

3. **Check filter is being called:**
   - Add logging: `logger.debug(f"Filtering response, show_tool_calls={show_tool_calls}")`
   - Check gateway logs for this message

4. **Verify response path:**
   - Find where response text is created
   - Trace to where it's sent to Telegram
   - Ensure filter is applied between these points
