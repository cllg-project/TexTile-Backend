<?xml version="1.0" encoding="UTF-8"?>
<!--
  tei-to-html.xsl - Readable view of the corpus: TEI (P5) -> HTML fragment.

  * EXCERPT-ROBUST. The input is whatever subtree dapytains hands over (a whole
    <TEI>, a reconstructed <TEI><text><body>...one unit...</body></text></TEI>,
    or a bare <div>/<l>). Nothing here assumes a teiHeader, and a low-priority
    catch-all renders any element not named below, so no text is dropped.

  * LEIDEN-AWARE. The corpus encodes Leiden-convention sigla as TEI (see
    scripts/leiden_convert.py, and retro-leiden.xsl for the way back). This
    stylesheet shows them with the usual sigla again, each one wrapped in a
    <span class="lei"> so that a page can switch them off (class "no-sigla" on
    any ancestor, see site.css):

      <supplied reason="lost">a</supplied>             [a]
      <supplied reason="lost">a</supplied><gap reason="lost" quantity="5" unit="character"/>
                                                       [a.....]   (adjacent lacunae share one pair of brackets)
      <gap reason="lost" quantity="3" unit="character"/>   [...]
      <gap reason="lost" extent="±10"/>                 [±10]      (@extent verbatim, as retro-leiden.xsl does)
      <gap reason="lost" extent="unknown"/>             [ ]
      <gap reason="lost" quantity="3" unit="line"/>     [lacuna: 3 lines]
      <gap reason="illegible" quantity="2" .../>        ..
      <unclear>ab</unclear>                             a b with a dotted underline (the dot below each letter)
      <supplied reason="omitted">a</supplied>           ⟨a⟩
      <surplus>a</surplus>                              {a}
      <del>a</del>                                      ⟦a⟧
      <add>a</add>                                      ⸌a⸍

  * Output is an HTML *fragment*, method="html", no indentation (verse and
    inline whitespace are significant). Every construct carries a stable
    `tei-*` class, listed in xslt/site.css.

  * A poem without a <head> (a <div @n> holding <l> or <lg>) gets a heading made of its citation
    number ("1", "2.3"), class "tei-head tei-head-auto", so each poem opens clearly.

  * Ids, for linking from the citation tree: a <div>/<l> with @n gets
    id="n-<ancestor div @n and own @n joined by .>", a <pb> gets id="pb-<n>",
    a <cb> "cb-<n>" and a <milestone> "ms-<n>".
-->
<xsl:stylesheet version="3.0"
    xmlns:xsl="http://www.w3.org/1999/XSL/Transform"
    xmlns:xs="http://www.w3.org/2001/XMLSchema"
    xmlns:f="urn:cllg:html-functions"
    xpath-default-namespace="http://www.tei-c.org/ns/1.0"
    exclude-result-prefixes="xs f">

  <xsl:output method="html" encoding="UTF-8" omit-xml-declaration="yes" indent="no"/>
  <xsl:strip-space elements="div lg sp list TEI text body group"/>

  <!-- Longest run of dots written out for a lacuna of known size; longer ones are summarised. -->
  <xsl:param name="max-dots" as="xs:integer" select="24"/>

  <!-- ============================================================= -->
  <!-- Helpers                                                        -->
  <!-- ============================================================= -->

  <!-- A node that stands for a lost stretch of text. -->
  <xsl:function name="f:is-lost" as="xs:boolean">
    <xsl:param name="node" as="node()?"/>
    <xsl:sequence select="exists($node/self::supplied[@reason = 'lost'] | $node/self::gap[@reason = 'lost'])"/>
  </xsl:function>

  <!-- Blanks and elements that print no text do not interrupt a lacuna. -->
  <xsl:function name="f:transparent" as="xs:boolean">
    <xsl:param name="node" as="node()"/>
    <xsl:sequence select="exists($node/self::text()[not(normalize-space())] | $node/self::pb | $node/self::cb | $node/self::milestone)"/>
  </xsl:function>

  <xsl:function name="f:prev-lost" as="xs:boolean">
    <xsl:param name="node" as="node()"/>
    <xsl:sequence select="f:is-lost($node/preceding-sibling::node()[not(f:transparent(.))][1])"/>
  </xsl:function>

  <xsl:function name="f:next-lost" as="xs:boolean">
    <xsl:param name="node" as="node()"/>
    <xsl:sequence select="f:is-lost($node/following-sibling::node()[not(f:transparent(.))][1])"/>
  </xsl:function>

  <!-- A siglum: shown with the Leiden convention, hidden when the page asks for plain text. -->
  <xsl:template name="siglum">
    <xsl:param name="text" as="xs:string"/>
    <xsl:param name="kind" as="xs:string"/>
    <span class="lei lei-{$kind}" aria-hidden="true"><xsl:value-of select="$text"/></span>
  </xsl:template>

  <xsl:function name="f:dots" as="xs:string">
    <xsl:param name="n" as="xs:integer"/>
    <xsl:sequence select="string-join((1 to $n) ! '.', '')"/>
  </xsl:function>

  <!-- <... rend="indent(1.5)"> -> 1.5 (the print indentation, in em units of the source), else 0 -->
  <xsl:function name="f:indent" as="xs:double">
    <xsl:param name="node" as="element()"/>
    <xsl:sequence select="(for $m in analyze-string($node/@rend, 'indent\(\s*([0-9.]+)\s*\)')//*:group[@nr = 1] return xs:double($m), 0e0)[1]"/>
  </xsl:function>

  <xsl:template name="indent">
    <xsl:param name="min" select="0"/>
    <xsl:variable name="n" select="f:indent(.)"/>
    <xsl:if test="$n gt $min"><xsl:attribute name="style" select="'--i:' || min(($n, 12)) * 1.5 || 'em'"/></xsl:if>
  </xsl:template>

  <!-- Citation path of a div/l: its ancestors' @n joined by '.', e.g. 2.14.3 (the edition div, whose @n is the urn, is not part of it) -->
  <xsl:function name="f:cite-path" as="xs:string">
    <xsl:param name="node" as="element()"/>
    <xsl:sequence select="string-join(($node/ancestor-or-self::*[self::div or self::l][not(@type = 'edition' or starts-with(@n, 'urn:'))]/@n)/string(), '.')"/>
  </xsl:function>

  <!-- ============================================================= -->
  <!-- Entry point                                                    -->
  <!-- ============================================================= -->
  <xsl:template match="/">
    <xsl:apply-templates select="*"/>
  </xsl:template>

  <xsl:template match="teiHeader | facsimile | fsdDecl"/>

  <xsl:template match="TEI | text | body | group">
    <xsl:apply-templates/>
  </xsl:template>

  <!-- ============================================================= -->
  <!-- Block structure                                                -->
  <!-- ============================================================= -->

  <xsl:template match="div">
    <section class="tei-div">
      <xsl:if test="@n"><xsl:attribute name="id" select="'n-' || f:cite-path(.)"/></xsl:if>
      <xsl:if test="@type"><xsl:attribute name="data-type" select="@type"/></xsl:if>
      <!-- citation tag in the margin of a leaf div; a div with a <head> shows it in the heading, one with
           child divs leaves it to the leaves, which carry the full path (2.14.3) -->
      <xsl:choose>
        <!-- a poem (a div holding lines) without a <head>: its citation number stands in as the head -->
        <xsl:when test="@n and not(head) and (l or lg)">
          <xsl:element name="h{min((max((count(ancestor::div) + 2, 2)), 6))}">
            <xsl:attribute name="class">tei-head tei-head-auto</xsl:attribute>
            <xsl:attribute name="title" select="string-join((@type, @subtype, f:cite-path(.)), ' ')"/>
            <xsl:value-of select="f:cite-path(.)"/>
          </xsl:element>
        </xsl:when>
        <xsl:when test="@n and not(head) and not(div)">
          <span class="tei-ref-n" title="{string-join((@type, f:cite-path(.)), ' ')}"><xsl:value-of select="f:cite-path(.)"/></span>
        </xsl:when>
      </xsl:choose>
      <xsl:apply-templates/>
    </section>
  </xsl:template>

  <xsl:template match="head">
    <xsl:variable name="depth" select="count(ancestor::div)"/>
    <xsl:element name="h{min((max(($depth + 1, 2)), 6))}">
      <xsl:attribute name="class">tei-head</xsl:attribute>
      <xsl:if test="parent::div/@n"><span class="tei-ref-n tei-ref-inline"><xsl:value-of select="f:cite-path(parent::div)"/></span></xsl:if>
      <xsl:apply-templates/>
    </xsl:element>
  </xsl:template>

  <xsl:template match="label[@type = 'head']">
    <span class="tei-head-label"><xsl:apply-templates/></span>
  </xsl:template>
  <xsl:template match="label[@type = 'speaker']">
    <span class="tei-speaker"><xsl:apply-templates/></span>
  </xsl:template>
  <xsl:template match="label">
    <span class="tei-label">
      <xsl:if test="@type"><xsl:attribute name="data-type" select="@type"/></xsl:if>
      <xsl:apply-templates/>
    </span>
  </xsl:template>

  <xsl:template match="p">
    <p class="tei-p"><xsl:call-template name="indent"><xsl:with-param name="min" select="1"/></xsl:call-template><xsl:apply-templates/></p>
  </xsl:template>
  <!-- Lexicon entry: hanging indent, the lemma sticks out at the left. Printed line breaks become spaces. -->
  <xsl:template match="p[@type = 'entry']">
    <p class="tei-p tei-entry" data-type="entry" style="padding-left:2em;text-indent:-2em;margin:.35em 0">
      <xsl:if test="@n"><xsl:attribute name="id" select="'n-' || f:cite-path(.)"/></xsl:if>
      <xsl:apply-templates/>
    </p>
  </xsl:template>
  <xsl:template match="p[@type = 'entry']//lb[not(@break = 'no')]" priority="3"><xsl:text> </xsl:text></xsl:template>
  <xsl:template match="p[@type = 'entry']//lb[@break = 'no']" priority="3"/>
  <xsl:template match="ab">
    <p class="tei-ab"><xsl:apply-templates/></p>
  </xsl:template>

  <!-- Verse. Numbers are shown every fifth line, as in print; the others stay in data-n and the id. -->
  <xsl:template match="lg">
    <div class="tei-lg">
      <xsl:if test="@type"><xsl:attribute name="data-type" select="@type"/></xsl:if>
      <xsl:apply-templates/>
    </div>
  </xsl:template>

  <xsl:template match="l">
    <div class="tei-l">
      <xsl:if test="@n">
        <xsl:attribute name="id" select="'n-' || f:cite-path(.)"/>
        <xsl:attribute name="data-n" select="@n"/>
        <xsl:if test="matches(@n, '^[0-9]+$') and xs:integer(@n) mod 5 = 0"><xsl:attribute name="class">tei-l tei-l5</xsl:attribute></xsl:if>
      </xsl:if>
      <xsl:call-template name="indent"/>
      <xsl:apply-templates/>
    </div>
  </xsl:template>

  <xsl:template match="sp"><div class="tei-sp"><xsl:apply-templates/></div></xsl:template>
  <xsl:template match="speaker"><span class="tei-speaker"><xsl:apply-templates/></span></xsl:template>

  <xsl:template match="list"><ul class="tei-list"><xsl:apply-templates/></ul></xsl:template>
  <xsl:template match="item"><li class="tei-item"><xsl:apply-templates/></li></xsl:template>

  <!-- Figures are placeholders: the corpus ships no images. -->
  <xsl:template match="figure">
    <figure class="tei-figure"><span class="tei-figure-mark">[figure]</span><xsl:apply-templates select="figDesc | head"/></figure>
  </xsl:template>
  <xsl:template match="figDesc"><figcaption class="tei-figdesc"><xsl:apply-templates/></figcaption></xsl:template>

  <xsl:template match="trailer"><p class="tei-trailer"><xsl:apply-templates/></p></xsl:template>

  <!-- ============================================================= -->
  <!-- Inline                                                         -->
  <!-- ============================================================= -->

  <!-- <hi>: every @rend token becomes a class (letter-spacing, overline, small, ...);
       the element is semantic where HTML has one. -->
  <xsl:template match="hi">
    <xsl:variable name="rend" select="tokenize(normalize-space(@rend), ' ')[. != '']"/>
    <xsl:variable name="name" select="
      if ($rend = ('superscript', 'sup')) then 'sup'
      else if ($rend = ('subscript', 'sub')) then 'sub'
      else if ($rend = ('italic', 'i', 'ital')) then 'em'
      else if ($rend = ('bold', 'b')) then 'strong'
      else 'span'"/>
    <xsl:element name="{$name}">
      <xsl:attribute name="class" select="string-join(('tei-hi', $rend ! ('rend-' || .)), ' ')"/>
      <xsl:apply-templates/>
    </xsl:element>
  </xsl:template>

  <!-- Apparatus: the reading text, the variant on hover. -->
  <xsl:template match="choice">
    <xsl:variable name="reading" select="(corr, expan, reg)[1]"/>
    <xsl:variable name="variant" select="(sic, abbr, orig)[1]"/>
    <span class="tei-choice">
      <xsl:if test="$variant"><xsl:attribute name="title" select="normalize-space(string($variant))"/></xsl:if>
      <xsl:apply-templates select="if ($reading) then $reading/node() else *[1]/node()"/>
    </span>
  </xsl:template>
  <!-- Critical apparatus: the lemma (else the first reading) in the text, the other readings and their witnesses on hover. -->
  <xsl:template match="app">
    <xsl:variable name="reading" select="(lem, rdg)[1]"/>
    <span class="tei-app">
      <xsl:variable name="others" select="(rdg | wit) except $reading"/>
      <xsl:if test="$others">
        <xsl:attribute name="title" select="string-join($others ! (normalize-space(.) || (if (@wit) then ' (' || @wit || ')' else '')), '; ')"/>
      </xsl:if>
      <xsl:apply-templates select="$reading/node()"/>
    </span>
  </xsl:template>

  <xsl:template match="corr | expan | reg | sic | abbr | orig">
    <span class="tei-{local-name()}"><xsl:apply-templates/></span>
  </xsl:template>

  <xsl:template match="foreign">
    <span class="tei-foreign">
      <xsl:if test="@xml:lang"><xsl:attribute name="lang" select="@xml:lang"/></xsl:if>
      <xsl:apply-templates/>
    </span>
  </xsl:template>

  <!-- == Leiden sigla == -->

  <!-- Lost text: [ ... ]. A run of adjacent lost elements shares one pair of brackets. -->
  <xsl:template match="supplied[@reason = 'lost']">
    <xsl:if test="not(f:prev-lost(.))"><xsl:call-template name="siglum"><xsl:with-param name="text" select="'['"/><xsl:with-param name="kind" select="'open'"/></xsl:call-template></xsl:if>
    <span class="tei-supplied tei-lost" title="restored: lost in the witness"><xsl:apply-templates/></span>
    <xsl:if test="not(f:next-lost(.))"><xsl:call-template name="siglum"><xsl:with-param name="text" select="']'"/><xsl:with-param name="kind" select="'close'"/></xsl:call-template></xsl:if>
  </xsl:template>

  <xsl:template match="gap[@reason = 'lost']">
    <xsl:variable name="quantity" select="if (@quantity castable as xs:integer) then xs:integer(@quantity) else ()"/>
    <xsl:variable name="label" select="normalize-space(string-join(('lost:', (@quantity, @extent)[1], @unit), ' '))"/>
    <xsl:if test="not(f:prev-lost(.))"><xsl:call-template name="siglum"><xsl:with-param name="text" select="'['"/><xsl:with-param name="kind" select="'open'"/></xsl:call-template></xsl:if>
    <span class="tei-gap tei-lost" title="{$label}">
      <xsl:choose>
        <xsl:when test="@unit = 'line'">
          <span class="tei-gap-lines"><xsl:value-of select="'lacuna' || (if ($quantity) then ': ' || $quantity || ' line' || (if ($quantity != 1) then 's' else '') else '')"/></span>
        </xsl:when>
        <xsl:when test="@extent and @extent != 'unknown'"><xsl:value-of select="@extent"/></xsl:when>
        <xsl:when test="$quantity and $quantity le $max-dots"><xsl:value-of select="f:dots($quantity)"/></xsl:when>
        <xsl:when test="$quantity">&#x2026;<xsl:value-of select="$quantity"/>&#x2026;</xsl:when>
        <xsl:otherwise>&#160;</xsl:otherwise>
      </xsl:choose>
    </span>
    <xsl:if test="not(f:next-lost(.))"><xsl:call-template name="siglum"><xsl:with-param name="text" select="']'"/><xsl:with-param name="kind" select="'close'"/></xsl:call-template></xsl:if>
  </xsl:template>

  <!-- Illegible: one dot per letter, no brackets. -->
  <xsl:template match="gap[@reason = 'illegible']">
    <xsl:variable name="quantity" select="if (@quantity castable as xs:integer) then xs:integer(@quantity) else 1"/>
    <span class="tei-gap tei-illegible" title="illegible, {$quantity} character{if ($quantity != 1) then 's' else ''}">
      <xsl:value-of select="if ($quantity le $max-dots) then f:dots($quantity) else '&#x2026;' || $quantity || '&#x2026;'"/>
    </span>
  </xsl:template>

  <!-- Any other gap (no @reason): an editorial omission. -->
  <xsl:template match="gap">
    <span class="tei-gap" title="{normalize-space(string-join((@reason, @extent, @unit), ' '))}">[&#x2026;]</span>
  </xsl:template>

  <!-- Added by the editor to the transmitted text: ⟨ ⟩ -->
  <xsl:template match="supplied">
    <xsl:call-template name="siglum"><xsl:with-param name="text" select="'&#x27E8;'"/><xsl:with-param name="kind" select="'open'"/></xsl:call-template>
    <span class="tei-supplied tei-omitted" title="supplied by the editor"><xsl:apply-templates/></span>
    <xsl:call-template name="siglum"><xsl:with-param name="text" select="'&#x27E9;'"/><xsl:with-param name="kind" select="'close'"/></xsl:call-template>
  </xsl:template>

  <!-- Surplus: { } -->
  <xsl:template match="surplus">
    <xsl:call-template name="siglum"><xsl:with-param name="text" select="'{'"/><xsl:with-param name="kind" select="'open'"/></xsl:call-template>
    <span class="tei-surplus" title="surplus: to be deleted"><xsl:apply-templates/></span>
    <xsl:call-template name="siglum"><xsl:with-param name="text" select="'}'"/><xsl:with-param name="kind" select="'close'"/></xsl:call-template>
  </xsl:template>

  <!-- Deleted in the witness: ⟦ ⟧ -->
  <xsl:template match="del">
    <xsl:call-template name="siglum"><xsl:with-param name="text" select="'&#x27E6;'"/><xsl:with-param name="kind" select="'open'"/></xsl:call-template>
    <del class="tei-del" title="deleted in the witness"><xsl:apply-templates/></del>
    <xsl:call-template name="siglum"><xsl:with-param name="text" select="'&#x27E7;'"/><xsl:with-param name="kind" select="'close'"/></xsl:call-template>
  </xsl:template>

  <!-- Added in the witness: ⸌ ⸍ -->
  <xsl:template match="add">
    <xsl:call-template name="siglum"><xsl:with-param name="text" select="'&#x2E0C;'"/><xsl:with-param name="kind" select="'open'"/></xsl:call-template>
    <ins class="tei-add" title="added in the witness"><xsl:apply-templates/></ins>
    <xsl:call-template name="siglum"><xsl:with-param name="text" select="'&#x2E0D;'"/><xsl:with-param name="kind" select="'close'"/></xsl:call-template>
  </xsl:template>

  <!-- Uncertain letters: the Leiden dot below, drawn by CSS so the text stays copyable. -->
  <xsl:template match="unclear">
    <span class="tei-unclear" title="uncertain reading"><xsl:apply-templates/></span>
  </xsl:template>

  <!-- == Other inline == -->

  <xsl:template match="seg[@type = 'lemma']">
    <strong class="tei-seg tei-lemma" style="font-weight:700"><xsl:apply-templates/></strong>
  </xsl:template>
  <xsl:template match="seg[@type = 'new-citation']">
    <span class="tei-newcit" title="new citation unit">&#xB6;</span>
  </xsl:template>
  <xsl:template match="seg[@rend = 'Marginalia']">
    <span class="tei-seg tei-marginalia"><xsl:apply-templates/></span>
  </xsl:template>
  <xsl:template match="seg[starts-with(@type, 'Diagram') or starts-with(@type, 'table')]">
    <span class="tei-seg tei-diagram" data-type="{@type}"><xsl:apply-templates/></span>
  </xsl:template>
  <xsl:template match="seg">
    <span class="tei-seg">
      <xsl:if test="@type"><xsl:attribute name="data-type" select="@type"/></xsl:if>
      <xsl:apply-templates/>
    </span>
  </xsl:template>

  <xsl:template match="w"><span class="tei-w"><xsl:apply-templates/></span></xsl:template>
  <xsl:template match="g">
    <span class="tei-g"><xsl:attribute name="title" select="'glyph: ' || (@ref, @type)[1]"/><xsl:apply-templates/></span>
  </xsl:template>

  <xsl:template match="quote"><q class="tei-quote"><xsl:apply-templates/></q></xsl:template>
  <xsl:template match="q"><span class="tei-q"><xsl:apply-templates/></span></xsl:template>
  <xsl:template match="cit"><span class="tei-cit"><xsl:apply-templates/></span></xsl:template>

  <!-- <bibl type="fragment-source">: where a fragment is quoted from; ordinary <bibl>: a reference. -->
  <xsl:template match="bibl[@type = 'fragment-source']">
    <span class="tei-bibl tei-fragment-source"><xsl:apply-templates/></span>
  </xsl:template>
  <xsl:template match="bibl"><span class="tei-bibl"><xsl:apply-templates/></span></xsl:template>

  <xsl:template match="ref">
    <xsl:choose>
      <xsl:when test="matches(@target, '^https?://')"><a class="tei-ref" href="{@target}"><xsl:apply-templates/></a></xsl:when>
      <xsl:otherwise><span class="tei-ref"><xsl:apply-templates/></span></xsl:otherwise>
    </xsl:choose>
  </xsl:template>

  <!-- Notes: folded to a marker, opened on hover or focus. -->
  <xsl:template match="note">
    <span class="tei-note" tabindex="0">
      <xsl:if test="@type"><xsl:attribute name="data-type" select="@type"/></xsl:if>
      <span class="tei-note-mark">&#x2731;</span>
      <span class="tei-note-body"><xsl:apply-templates/></span>
    </span>
  </xsl:template>

  <!-- ============================================================= -->
  <!-- Milestones                                                     -->
  <!-- ============================================================= -->

  <!-- Page: | then a small superscript with the edition and page number. -->
  <xsl:template match="pb">
    <xsl:variable name="label" select="normalize-space(string-join((@ed, @n), ' '))"/>
    <xsl:if test="not(@break = 'no')"><xsl:text> </xsl:text></xsl:if>
    <span class="tei-pb">
      <xsl:if test="@n"><xsl:attribute name="id" select="'pb-' || @n"/></xsl:if>
      <xsl:if test="@ed"><xsl:attribute name="data-ed" select="@ed"/></xsl:if>
      <xsl:if test="$label != ''"><xsl:attribute name="title" select="'page ' || $label"/></xsl:if>
      <span class="tei-mark">|</span><xsl:if test="$label != ''"><sup class="tei-mark-label"><xsl:value-of select="$label"/></sup></xsl:if>
    </span>
    <xsl:if test="not(@break = 'no')"><xsl:text> </xsl:text></xsl:if>
  </xsl:template>

  <xsl:template match="cb">
    <xsl:variable name="label" select="normalize-space(string-join((@ed, @n), ' '))"/>
    <span class="tei-cb">
      <xsl:if test="@n"><xsl:attribute name="id" select="'cb-' || @n"/></xsl:if>
      <xsl:if test="$label != ''"><xsl:attribute name="title" select="'column ' || $label"/></xsl:if>
      <span class="tei-mark">&#x2016;</span><xsl:if test="$label != ''"><sup class="tei-mark-label"><xsl:value-of select="$label"/></sup></xsl:if>
    </span>
  </xsl:template>

  <xsl:template match="lb[@break = 'no']"><wbr class="tei-lb tei-lb-no"/></xsl:template>
  <xsl:template match="lb"><br class="tei-lb"/></xsl:template>
  <!-- A line break opening a list item would only leave an empty first line in the <li>. -->
  <xsl:template match="item/lb[not(preceding-sibling::node()[self::* or normalize-space()])]" priority="2"/>

  <!-- Milestone: a printed section/column/volume number from another edition. -->
  <xsl:template match="milestone">
    <xsl:variable name="label" select="normalize-space(string-join((@ed, @n), ' '))"/>
    <xsl:if test="$label != ''">
      <span class="tei-ms" data-unit="{@unit}" title="{string-join((@unit, @ed, @n), ' ')}">
        <xsl:if test="@n"><xsl:attribute name="id" select="'ms-' || @n"/></xsl:if>
        <xsl:value-of select="(if (@unit = 'section') then '&#xA7;&#160;' else if (@unit = 'column') then '&#x2016;&#160;' else if (@unit = 'volume') then 'vol.&#160;' else '')"/><xsl:value-of select="$label"/>
      </span>
    </xsl:if>
  </xsl:template>

  <xsl:template match="space">
    <span class="tei-space" style="width: {min((xs:integer((@quantity[. castable as xs:integer], '1')[1]), 24))}ch"/>
  </xsl:template>

  <xsl:template match="persName | placeName | orgName | name | abbr[not(parent::choice)] | author | editor | title | date | num">
    <span class="tei-{local-name()}"><xsl:apply-templates/></span>
  </xsl:template>

  <!-- ============================================================= -->
  <!-- Catch-all                                                      -->
  <!-- ============================================================= -->
  <xsl:template match="*" priority="-1">
    <span class="tei tei-{local-name()}"><xsl:apply-templates/></span>
  </xsl:template>

  <xsl:template match="text()"><xsl:value-of select="."/></xsl:template>

</xsl:stylesheet>
