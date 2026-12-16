"""The `model` field shadows dg.Resolvable.model(); loading the component must not print pydantic's warning."""
import importlib.util
import warnings
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent


def test_loading_emits_no_shadow_warning_and_model_still_configurable():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("default")
        spec = importlib.util.spec_from_file_location("_ollama_warn_check", HERE / "component.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    assert not [w for w in caught if "shadows an attribute" in str(w.message)]
    c = mod.OllamaInferenceAssetComponent(asset_name="enriched", upstream_asset_key="rows", prompt_template="{text}",
                                          model="mistral")
    assert c.model == "mistral"
    assert mod.OllamaInferenceAssetComponent.model_fields["model"].default == "llama3.2"
