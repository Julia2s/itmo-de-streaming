import argparse
import asyncio
import json
import math
from pathlib import Path
from threading import Lock

import httpx


LABELS = tuple("""
A B C D E F G H I J K L M N O P Q R S T U V W X Y Z AA AB AC AD AE AF AG AH AI AJ AK AL AM AN
AO AP AQ AR AS AT AU AV AW AX AY AZ BA BB BC BD BE BF BG BH BI BJ BK BL BM BN BO BP BR BS BT
BU BV BW BX BY CA CB CC CD CE CF CG CH CI CK CL CM CN CO CP CR CS CT CU CV CW CX CY DA DB DC
DD DE DF DG DH DI DJ DK DL DM DN DO DP DR DS DT DU DV DW DX DY EA EB EC ED EE EF EG EH EI EK
EL EM EN EO EP EQ ER ES ET EU EV EW EX EZ FA FB FC FD FE FF FG FH FI FK FL FM FN FO FP FR FS
FT FU FW FX FY GA GB GC GD GE GF GG GH GI GL GM GN GO GP GR GS GT GU GV GW GX GY HA HB HC HD
HE HF HG HH HI HK HL HM HN HO HP HQ HR HS HT HU HV HW HX HY HZ IA IB IC ID IE IF IG IH II IJ
IK IL IM IN IO IP IQ IR IS IT IU IV IW IX IZ JA JB JC JD JE JI JJ JK JM JO JP JR JS JT JU
""".split())


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _options(question):
    kind, criteria = question.get("type"), question.get("criteria")
    if kind == "noul" and (criteria is None or isinstance(criteria, dict) and criteria.keys() <= {"true", "false"}):
        options = dict(criteria or {"false": "False", "true": "True"})
        for name, default in (("false", "False"), ("true", "True")):
            options.setdefault(name, default)
    elif kind == "choice" and isinstance(criteria, dict):
        options = criteria
    elif kind == "score" and isinstance(criteria, list):
        options = {str(i): value for i, value in enumerate(criteria)}
    else:
        raise ValueError("expected criteria for choice, noul or score")
    if not 2 <= len(options) <= len(LABELS) or any(not isinstance(name, str) or not name for name in options):
        raise ValueError("expected 2 to 256 options with nonempty names")
    return kind, options


def _image_url(image):
    if isinstance(image, dict):
        image = image.get("image_url", image)
        if isinstance(image, dict):
            image = image.get("url")
    if not isinstance(image, str) or not image.startswith("data:image/") or ";base64," not in image:
        raise ValueError("images must be inline data:image/...;base64 URLs")
    return image


class TDecisionClient:
    def __init__(self, url=None, model_path=None, *, backend="sglang", revision=None,
                 concurrency=32, timeout=180):
        from transformers import AutoTokenizer
        from transformers.utils.hub import cached_file

        if backend not in ("sglang", "vllm", "llama"):
            raise ValueError(f"unsupported backend {backend!r}")
        self._vllm = backend == "vllm"
        self._llama = backend == "llama"
        if (self._vllm or self._llama) and not model_path:
            raise ValueError("pass model_path with the checkpoint's tokenizer and New256 profile")
        if concurrency < 1:
            raise ValueError("concurrency must be positive")
        limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)
        url = url or ("http://127.0.0.1:8080" if self._llama else
                      "http://127.0.0.1:8000" if self._vllm else "http://127.0.0.1:30000")
        self._http = dict(base_url=url.rstrip("/"), timeout=timeout, limits=limits)
        with httpx.Client(**self._http) as client:
            if self._llama:
                [served] = client.get("/v1/models").raise_for_status().json()["data"]
                self.model = served["id"]
                self._llama_vocab = int(served["meta"]["n_vocab"])
                source = model_path
                info = {"is_multimodal": "image" in served["architecture"]["input_modalities"]}
                if info["is_multimodal"]:
                    self._llama_media_marker = client.get("/props").raise_for_status().json()["media_marker"]
            elif self._vllm:
                from transformers import AutoConfig

                [served] = client.get("/v1/models").raise_for_status().json()["data"]
                self.model = served["id"]
                source = model_path
                info = {"is_multimodal": hasattr(AutoConfig.from_pretrained(source, revision=revision),
                                                  "vision_config")}
            else:
                info = client.get("/model_info").raise_for_status().json()
                self.model = info.get("served_model_name") or info["model_path"]
                source = model_path or info.get("tokenizer_path") or info["model_path"]
        try:
            path = cached_file(source, "new256-profile.json", revision=revision)
        except OSError as exc:
            raise ValueError("pass a model_path containing the served model's New256 profile") from exc
        profile = json.loads(Path(path).read_text())
        self.token_ids = profile["token_ids"]
        if (profile.get("contract_id") != "oss-new256-ascii-v1"
                or profile.get("status") != "verified"
                or len(self.token_ids) != len(LABELS)
                or any(type(token) is not int or token < 0 for token in self.token_ids)
                or len(set(self.token_ids)) != len(LABELS)):
            raise ValueError("expected the verified New256 label map")
        self.tokenizer = AutoTokenizer.from_pretrained(source, revision=revision)
        self.processor = None
        if info.get("has_image_understanding", info.get("is_multimodal", False)):
            from transformers import AutoProcessor

            self.processor = AutoProcessor.from_pretrained(source, revision=revision)
        self._sync = httpx.Client(**self._http)
        self._async = None
        self._tokenizer_lock = Lock()

    def _plan(self, request):
        if not isinstance(request, dict) or "state" not in request:
            raise ValueError("request must contain state")
        if request.get("model", self.model) != self.model:
            raise ValueError(f"this adapter serves {self.model!r}")
        questions = request.get("questions")
        if not isinstance(questions, dict) or not questions or not all(isinstance(q, dict) for q in questions.values()):
            raise ValueError("questions must be a nonempty object of question objects")
        images = request.get("images", [])
        if not isinstance(images, list):
            raise ValueError("images must be a list")
        images = [_image_url(image) for image in images]
        if images and self.processor is None:
            raise ValueError("the served model does not support images")

        plans, prompts, labels, messages, llama_prompts = [], [], [], [], []
        state = _json(request["state"])
        for qid, question in questions.items():
            kind, options = _options(question)
            instructions = question.get("instructions") or ""
            if not isinstance(instructions, str):
                instructions = _json(instructions)
            choices = [
                name if value is None or value == "" else value if isinstance(value, str) else _json(value)
                for name, value in options.items()
            ]
            codes = LABELS[:len(options)]
            content = (
                "Decide using the state below. Return only the label of the best option.\n"
                f"State:\n{state}\nQuestion:\n{instructions}\nOptions:\n"
                + "\n".join(f"{code}: {choice}" for code, choice in zip(codes, choices))
            )
            parts = content
            if images:
                parts = [{"type": "image"} for _ in images] + [{"type": "text", "text": content}]
            with self._tokenizer_lock:
                template = self.processor if images else self.tokenizer
                prompt = template.apply_chat_template(
                    [{"role": "user", "content": parts}],
                    tokenize=False, add_generation_prompt=True, enable_thinking=False,
                )
                input_ids = self.tokenizer.encode(prompt, add_special_tokens=False)
                extensions = self.tokenizer([prompt + code for code in codes], add_special_tokens=False)["input_ids"]
            if any(not ids or ids[:-1] != input_ids for ids in extensions):
                raise ValueError("a New256 label is not one token after the assistant prefix")
            ids = [ids[-1] for ids in extensions]
            if ids != self.token_ids[:len(codes)]:
                raise ValueError("label IDs differ from the checkpoint's New256 profile")
            if images and self._vllm:
                messages.append([{"role":"user", "content":[
                    *({"type":"image_url", "image_url":{"url":url}} for url in images),
                    {"type":"text", "text":content},
                ]}])
            if images and self._llama:
                marker = "<|vision_start|><|image_pad|><|vision_end|>"
                if prompt.count(marker) != len(images) or self._llama_media_marker in prompt:
                    raise ValueError("unexpected media markers in the rendered Qwen prompt")
                if any(not url.startswith("data:image/") for url in images):
                    raise ValueError("llama.cpp requires images as base64 data URLs")
                llama_prompts.append(dict(prompt_string=prompt.replace(marker, self._llama_media_marker),
                                          multimodal_data=[url.split(",", 1)[1] for url in images]))
            prompts.append(input_ids)
            labels.append(ids)
            plans.append((qid, kind, options))
        payload = dict(
            input_ids=prompts, token_ids_logprob=labels, return_logprob=True,
            logprob_start_len=-1, stream=False,
            sampling_params=dict(max_new_tokens=1, temperature=1.0, top_p=1.0, top_k=-1, min_p=0.0),
        )
        if images:
            payload["image_data"] = [images] * len(plans)
        if messages:
            payload["messages"] = messages
        if llama_prompts:
            payload["llama_prompts"] = llama_prompts
        return payload, plans

    def _answer(self, payload, plans, response):
        answers, tokens = {}, 0
        if not isinstance(response, list) or len(response) != len(plans):
            raise RuntimeError("inference backend returned the wrong number of results")
        for row, ids, (qid, kind, options) in zip(response, payload["token_ids_logprob"], plans):
            meta = row["meta_info"]
            [entries] = meta["output_token_ids_logprobs"]
            scores = {token: value for value, token, *_ in entries}
            if scores.keys() != set(ids) or len(entries) != len(ids):
                raise RuntimeError("inference backend returned incomplete or duplicate New256 logprobs")
            raw = [scores[token] for token in ids]
            if any(not math.isfinite(p) or p > 1e-6 for p in raw):
                raise RuntimeError("inference backend returned invalid New256 logprobs")
            peak = max(raw)
            weights = [math.exp(p - peak) for p in raw]
            total = math.fsum(weights)
            probabilities = [p / total for p in weights]
            n = len(ids)
            top = probabilities.index(max(probabilities))
            distribution = dict(zip(options, probabilities))
            answer = dict(type=kind, x_label_mass=math.exp(peak) * total)
            if kind == "noul":
                answer["noul"] = distribution["true"]
            elif kind == "choice":
                confidence = (n * probabilities[top] - 1) / (n - 1)
                answer.update(choice=list(options)[top], probabilities=distribution, confidence=max(0., confidence))
            else:
                uniform_spread = math.fsum(abs(i - (n - 1) / 2) for i in range(n)) / n
                spread = math.fsum(abs(i - top) * p for i, p in enumerate(probabilities))
                answer.update(score=math.fsum(i * p for i, p in enumerate(probabilities)),
                              probabilities=distribution, legend=options, confidence=max(0., 1 - spread / uniform_spread))
            answers[qid] = answer
            tokens += meta["prompt_tokens"]
        return dict(model=self.model, answers=answers, usage=dict(input_tokens=tokens, output_tokens=0))

    def _vllm_calls(self, payload):
        for index, (tokens, ids) in enumerate(zip(payload["input_ids"], payload["token_ids_logprob"], strict=True)):
            for start in range(0, len(ids), 128):
                subset = ids[start:start+128]
                args = dict(model=self.model, temperature=0.0, max_tokens=1, ignore_eos=True,
                            logprob_token_ids=subset, return_tokens_as_token_ids=True,
                            add_special_tokens=False)
                if "messages" in payload:
                    args.update(messages=payload["messages"][index], logprobs=True,
                                chat_template_kwargs={"enable_thinking":False},
                                add_generation_prompt=True)
                    path = "/v1/chat/completions"
                else:
                    args.update(prompt=tokens, logprobs=1)
                    path = "/v1/completions"
                yield index, path, args

    def _vllm_rows(self, calls, responses, size):
        rows = [{"meta_info":{"output_token_ids_logprobs":[[]]}} for _ in range(size)]
        for (index, _, args), response in zip(calls, responses, strict=True):
            value = response.raise_for_status().json()
            [choice] = value["choices"]
            if "messages" in args:
                [position] = choice["logprobs"]["content"]
                values = {item["token"]: item["logprob"] for item in position["top_logprobs"]}
            else:
                [values] = choice["logprobs"]["top_logprobs"]
            meta = rows[index]["meta_info"]
            observed = value["usage"]["prompt_tokens"]
            if meta.setdefault("prompt_tokens", observed) != observed:
                raise RuntimeError("vLLM changed the input between label slices")
            for token in args["logprob_token_ids"]:
                name = f"token_id:{token}"
                if name not in values:
                    raise RuntimeError(f"vLLM did not return logprob for requested ID {token}")
                meta["output_token_ids_logprobs"][0].append((values[name], token))
        return rows

    def _llama_calls(self, payload):
        for prompt, ids in zip(payload.get("llama_prompts", payload["input_ids"]),
                               payload["token_ids_logprob"], strict=True):
            yield ids, dict(prompt=prompt, n_predict=1, temperature=0.0,
                            cache_prompt=False, stream=False, ignore_eos=True,
                            n_probs=self._llama_vocab,
                            post_sampling_probs=False)

    @staticmethod
    def _llama_row(ids, response):
        value = response.raise_for_status().json()
        [position] = value["completion_probabilities"]
        selected = set(ids)
        scores = [(row["logprob"], row["id"]) for row in position["top_logprobs"]
                  if row["id"] in selected]
        if len(scores) != len(selected):
            return None
        return {"meta_info": {"prompt_tokens": value["tokens_evaluated"],
                              "output_token_ids_logprobs": [scores]}}

    def decide(self, request):
        payload, plans = self._plan(request)
        if self._llama:
            rows = []
            for ids, args in self._llama_calls(payload):
                row = self._llama_row(ids, self._sync.post("/completion", json=args))
                if row is None and args["n_probs"] != self._llama_vocab:
                    row = self._llama_row(ids, self._sync.post("/completion",
                                         json=dict(args, n_probs=self._llama_vocab)))
                if row is None:
                    raise RuntimeError("llama.cpp did not return all requested New256 IDs")
                rows.append(row)
        elif self._vllm:
            calls = list(self._vllm_calls(payload))
            responses = [self._sync.post(path, json=args) for _,path,args in calls]
            rows = self._vllm_rows(calls, responses, len(plans))
        else:
            rows = self._sync.post("/generate", json=payload).raise_for_status().json()
        return self._answer(payload, plans, rows)

    async def adecide(self, request):
        return await self._send(*await asyncio.to_thread(self._plan, request))

    async def _send(self, payload, plans):
        if self._async is None:
            self._async = httpx.AsyncClient(**self._http)
        if self._llama:
            async def fetch(ids, args):
                row = self._llama_row(ids, await self._async.post("/completion", json=args))
                if row is None and args["n_probs"] != self._llama_vocab:
                    row = self._llama_row(ids, await self._async.post(
                        "/completion", json=dict(args, n_probs=self._llama_vocab)))
                if row is None:
                    raise RuntimeError("llama.cpp did not return all requested New256 IDs")
                return row

            rows = await asyncio.gather(*(fetch(ids, args) for ids, args in self._llama_calls(payload)))
        elif self._vllm:
            calls = list(self._vllm_calls(payload))
            responses = await asyncio.gather(*(self._async.post(path, json=args) for _,path,args in calls))
            rows = self._vllm_rows(calls, responses, len(plans))
        else:
            response = await self._async.post("/generate", json=payload)
            rows = response.raise_for_status().json()
        return self._answer(payload, plans, rows)

    def close(self):
        self._sync.close()

    async def aclose(self):
        if self._async is not None:
            await self._async.aclose()
            self._async = None
        self.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--backend", choices=("sglang", "vllm", "llama"), default="sglang")
    parser.add_argument("--url")
    parser.add_argument("--model-path")
    parser.add_argument("--revision")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--concurrency", type=int, default=32)
    args = parser.parse_args()
    from aiohttp import web

    client = TDecisionClient(args.url, args.model_path, backend=args.backend,
                        revision=args.revision, concurrency=args.concurrency)

    async def endpoint(request):
        try:
            body = await request.json()
            payload, plans = await asyncio.to_thread(client._plan, body)
        except ValueError as exc:
            return web.json_response({"error": str(exc)}, status=422)
        try:
            return web.json_response(await client._send(payload, plans))
        except httpx.TimeoutException:
            return web.json_response({"error": "inference backend timed out"}, status=504)
        except httpx.HTTPStatusError as exc:
            status = exc.response.status_code
            detail = exc.response.text if status in (400, 413, 422) else "inference request failed"
            return web.json_response({"error": detail}, status=status if status in (400, 413, 422) else 502)
        except (httpx.RequestError, RuntimeError, ValueError, KeyError, TypeError):
            return web.json_response({"error": "invalid or unavailable inference response"}, status=502)

    async def cleanup(app):
        await client.aclose()

    app = web.Application(client_max_size=16 * 1024**2)
    app.router.add_post("/v1/systemone", endpoint)
    app.on_cleanup.append(cleanup)
    web.run_app(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
