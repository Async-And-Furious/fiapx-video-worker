import json
import uuid

USER_ID = "a4f8e2c1-1111-2222-3333-444455556666"


def solicitacao_json(video_id: str | None = None, **sobrescrever: object) -> str:
    video_id = video_id or str(uuid.uuid4())
    corpo: dict[str, object] = {
        "eventId": str(uuid.uuid4()),
        "eventType": "VideoProcessamentoSolicitado",
        "schemaVersion": 1,
        "videoId": video_id,
        "userId": USER_ID,
        "occurredAt": "2026-12-03T14:32:07.481Z",
        "payload": {"chaveVideo": f"videos/{USER_ID}/{video_id}/video.mp4"},
    }
    corpo.update(sobrescrever)
    return json.dumps(corpo)
