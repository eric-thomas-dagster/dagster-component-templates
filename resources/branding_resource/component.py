"""Branding: colors, logo, font and templates, set up once and shared by everything the project sends or shows."""
import re
from typing import Dict, List, Optional

import dagster as dg
from pydantic import Field, field_validator


class BrandingResource(dg.ConfigurableResource):
    """What the branding says, for your own assets too: context.resources.branding.accent_color."""

    company_name: Optional[str] = None
    accent_color: Optional[str] = None
    chart_colors: Optional[List[str]] = None
    logo_path: Optional[str] = None
    logo_url: Optional[str] = None
    font_family: Optional[str] = None
    font_files: Optional[List[str]] = None
    footer: Optional[str] = None
    pptx_template_path: Optional[str] = None
    pptx_templates: Optional[Dict[str, str]] = None
    pictures: Optional[Dict[str, str]] = None
    docx_template_path: Optional[str] = None
    docx_templates: Optional[Dict[str, str]] = None
    xlsx_templates: Optional[Dict[str, str]] = None
    letterhead_path: Optional[str] = None
    letterhead_top: Optional[float] = None
    letterhead_bottom: Optional[float] = None


class BrandingResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Your colors, logo, font and templates, set once and shared by every email, page, report, chart and slide deck in the project.
    A step uses it through branding_key, and its own settings go first."""

    resource_key: str = Field(default="branding", description="Name other steps use for this branding.")
    company_name: Optional[str] = Field(default=None, description="Your company's name.")
    accent_color: Optional[str] = Field(default=None, description="Your main color, such as #4136d1: links and lines in emails and pages, the first color in charts, title slides.")
    chart_colors: Optional[List[str]] = Field(default=None, description="More colors for charts, in order, such as ['#4136d1', '#f2a600']. Left empty, they are picked to go with the main color.")
    logo_path: Optional[str] = Field(default=None, description="Your logo as a PNG or JPG file, such as branding/logo.png in the project's defs folder. Files, pages and emails carry it with them.")
    logo_url: Optional[str] = Field(default=None, description="Web address of the logo, for pages and emails that should load it from there instead.")
    font_family: Optional[str] = Field(default=None, description="Font for pages and files, such as 'Georgia, serif'. Use one your readers have.")
    font_files: Optional[List[str]] = Field(default=None, description="The font's own files (.ttf), such as [branding/Archivo-Regular.ttf, branding/Archivo-Bold.ttf], so charts and PDF files look right wherever the project runs. Word, Excel and PowerPoint only name the font.")
    footer: Optional[str] = Field(default=None, description="Small line at the bottom of emails, pages and reports.")
    pptx_template_path: Optional[str] = Field(default=None, description="Your PowerPoint template (.pptx or .potx). Its own slides can be picked and filled in.")
    pptx_templates: Optional[Dict[str, str]] = Field(default=None, description="More PowerPoint templates by name, {name: path}.")
    pictures: Optional[Dict[str, str]] = Field(default=None, description="Pictures for slides by name, {name: path}, such as {workshop: branding/workshop.jpg}.")
    docx_template_path: Optional[str] = Field(default=None, description="Your Word template (.docx or .dotx). Write {{title}}, {{content}} or your own {{names}} in it to say where things go.")
    docx_templates: Optional[Dict[str, str]] = Field(default=None, description="More Word templates by name, {name: path}.")
    xlsx_templates: Optional[Dict[str, str]] = Field(default=None, description="Excel workbooks to fill in, by name, {name: path}.")
    letterhead_path: Optional[str] = Field(default=None, description="Your letterhead for PDF reports: a PNG, a JPG or a PDF.")
    letterhead_top: Optional[float] = Field(default=None, description="Inches kept free at the top of the letterhead (1.6 when empty).")
    letterhead_bottom: Optional[float] = Field(default=None, description="Inches kept free at the bottom of the letterhead (1.0 when empty).")

    @field_validator("accent_color", "chart_colors")
    @classmethod
    def _colors(cls, value):
        for color in [value] if isinstance(value, str) else value or []:
            if not re.fullmatch(r"#[0-9a-fA-F]{6}", color):  # a typo shows when the project loads, not in an email
                raise ValueError(f"{color!r} isn't a color; write it as # and six digits, such as #4136d1")
        return value

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        values = {k: v for k in BrandingResource.model_fields if (v := getattr(self, k, None)) is not None}
        return dg.Definitions(resources={self.resource_key: BrandingResource(**values)})
