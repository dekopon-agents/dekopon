import json
import sys

from release_prep import previous_release


def notes_request(tag):
    previous, _, _ = previous_release(tag.removeprefix("v"), f"refs/tags/{tag}")
    return {"tag_name": tag, "previous_tag_name": previous}


if __name__ == "__main__":
    print(json.dumps(notes_request(sys.argv[1])))
