import json
from solders.keypair import Keypair



def sign_message(signature_header, signature_payload, keypair):
    """GET 요청용 서명 (헤더 + 페이로드 merge)"""
    # 1. 헤더와 페이로드를 합칩니다.
    full_message = {**signature_header, **signature_payload}

    # 2. JSON 문자열로 만듭니다 (서버 검증용 정렬 및 공백 제거).
    message_json = json.dumps(full_message, sort_keys=True, separators=(',', ':'))
    
    # 3. 바이트로 변환합니다.
    message_bytes = message_json.encode('utf-8')
    
    # 4. 솔라나 키페어로 서명합니다.
    signature = keypair.sign_message(message_bytes)
    
    # 5. 결과 반환
    return message_json, str(signature)


def sign_order(payload: dict, keypair: Keypair) -> str:
    """POST 주문용 서명 (payload만 단독 서명, 헤더 없음)"""
    message_json = json.dumps(payload, sort_keys=True, separators=(',', ':'))
    message_bytes = message_json.encode('utf-8')
    signature = keypair.sign_message(message_bytes)
    return str(signature)
