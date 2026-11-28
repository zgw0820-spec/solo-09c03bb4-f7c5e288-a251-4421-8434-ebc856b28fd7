from fastapi import FastAPI
from fastapi.responses import FileResponse

from .routes import router

app = FastAPI(title="Redis Cluster 槽续迁操作页", version="1.0.0")
app.include_router(router)


@app.get("/", include_in_schema=False)
def index() -> FileResponse:
    return FileResponse("app/templates/index.html")
