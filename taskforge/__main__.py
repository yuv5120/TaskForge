"""Run the TaskForge API with `python -m taskforge`."""

import uvicorn

if __name__ == '__main__':
    uvicorn.run('taskforge.app:app', host='127.0.0.1', port=8000)
