<?xml version="1.0" encoding="UTF-8"?>
<!--
  tei-to-text.xsl - Plain text of the corpus: TEI (P5) -> text.

  Same contract as tei-to-html.xsl (the reader), so both can be fed the same dapytains passages:

  * EXCERPT-ROBUST. The input is whatever subtree dapytains hands over (a whole <TEI>, a reconstructed
    <TEI><text><body>...one unit...</body></text></TEI>, or a bare <div>/<l>). Nothing assumes a
    teiHeader, and a low-priority catch-all keeps the text of any element not named below.

  * One line per block (p, ab, head, l, item, sp, trailer); a blank line after a verse group or a
    paragraph-level div. Source line breaks are layout, not content: runs of white space collapse.
    <lb/> and <pb/> become a space, unless @break="no", where they join the two halves of a word
    (white space on either side of such a milestone is dropped).

  * LEIDEN-AWARE. $sigla = "yes" prints the editorial sigla as the reader does:
        [a]  [...]  [lacuna: 3 lines]  ..  ⟨a⟩  {a}  ⟦a⟧  ⸌a⸍
    $sigla = "no" (default) gives the plain reading text for searching:
        restored (lost / omitted) text, additions, unclear letters and the corrected/expanded/regularised
        reading of a <choice> are kept; lacunae, surplus text and deletions disappear.

  * Notes (<note>) are editorial commentary, not text: never part of the output, so they cannot be found
    by a search on it. (The reader HTML shows them folded to a marker.)

  The named template "plain-text" works on the context node, so other stylesheets can import this one
  (see tei-to-elastic.xsl).
-->
<xsl:stylesheet version="3.0"
    xmlns:xsl="http://www.w3.org/1999/XSL/Transform"
    xmlns:xs="http://www.w3.org/2001/XMLSchema"
    xmlns:f="urn:cllg:text-functions"
    xpath-default-namespace="http://www.tei-c.org/ns/1.0"
    exclude-result-prefixes="xs f">

  <xsl:output method="text" encoding="UTF-8"/>
  <xsl:strip-space elements="div lg sp list TEI text body group"/>

  <xsl:param name="sigla" as="xs:string" select="'no'"/>
  <!-- Longest run of dots written out for a lacuna of known size; longer ones are summarised. -->
  <xsl:param name="max-dots" as="xs:integer" select="24"/>

  <xsl:variable name="with-sigla" as="xs:boolean" select="$sigla = ('yes', 'true', '1')"/>

  <!-- ============================================================= -->
  <!-- Helpers (same notions as tei-to-html.xsl)                      -->
  <!-- ============================================================= -->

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

  <xsl:function name="f:dots" as="xs:string">
    <xsl:param name="n" as="xs:integer"/>
    <xsl:sequence select="string-join((1 to $n) ! '.', '')"/>
  </xsl:function>

  <!-- A milestone that cuts a word in two: <lb break="no"/>, <pb break="no"/>, <cb break="no"/>. -->
  <xsl:function name="f:glue" as="xs:boolean">
    <xsl:param name="node" as="node()?"/>
    <xsl:sequence select="exists($node/self::lb[@break = 'no'] | $node/self::pb[@break = 'no'] | $node/self::cb[@break = 'no'])"/>
  </xsl:function>

  <!-- Is the text node glued to the word on its left / right? -->
  <xsl:function name="f:glued-left" as="xs:boolean">
    <xsl:param name="node" as="node()"/>
    <xsl:sequence select="f:glue($node/preceding-sibling::node()[not(self::text()[not(normalize-space())])][1])"/>
  </xsl:function>
  <xsl:function name="f:glued-right" as="xs:boolean">
    <xsl:param name="node" as="node()"/>
    <xsl:sequence select="f:glue($node/following-sibling::node()[not(self::text()[not(normalize-space())])][1])"/>
  </xsl:function>

  <!-- Line by line: trim, drop blank lines; a line holding only U+E000 (end of a verse group or list)
       becomes one blank line, never at the ends and never twice in a row. -->
  <xsl:function name="f:tidy" as="xs:string">
    <xsl:param name="s" as="xs:string"/>
    <xsl:variable name="lines" select="for $l in tokenize($s, '\n') return normalize-space($l)"/>
    <xsl:variable name="kept" select="$lines[. != '']"/>
    <xsl:variable name="out" as="xs:string*">
      <xsl:for-each select="$kept">
        <xsl:variable name="i" select="position()"/>
        <xsl:choose>
          <xsl:when test=". = '&#xE000;'">
            <xsl:if test="$i gt 1 and $i lt count($kept) and $kept[$i - 1] != '&#xE000;'"><xsl:sequence select="''"/></xsl:if>
          </xsl:when>
          <xsl:otherwise><xsl:sequence select="."/></xsl:otherwise>
        </xsl:choose>
      </xsl:for-each>
    </xsl:variable>
    <xsl:sequence select="string-join($out, '&#10;')"/>
  </xsl:function>

  <!-- ============================================================= -->
  <!-- Entry points                                                   -->
  <!-- ============================================================= -->

  <xsl:template name="plain-text">
    <xsl:variable name="raw" as="xs:string">
      <xsl:variable name="out"><xsl:apply-templates select="."/></xsl:variable>
      <xsl:sequence select="string($out)"/>
    </xsl:variable>
    <xsl:value-of select="f:tidy($raw)"/>
  </xsl:template>

  <xsl:template match="/">
    <xsl:for-each select="*"><xsl:call-template name="plain-text"/></xsl:for-each>
    <xsl:text>&#10;</xsl:text>
  </xsl:template>

  <xsl:template match="teiHeader | facsimile | fsdDecl"/>

  <xsl:template match="TEI | text | body | group | div | front | back">
    <xsl:apply-templates/>
  </xsl:template>

  <!-- ============================================================= -->
  <!-- Blocks                                                         -->
  <!-- ============================================================= -->

  <xsl:template match="p | ab | head | l | item | sp | trailer | argument | byline | closer | opener | salute | signed | dateline">
    <xsl:text>&#10;</xsl:text><xsl:apply-templates/><xsl:text>&#10;</xsl:text>
  </xsl:template>

  <xsl:template match="lg | list">
    <xsl:text>&#10;</xsl:text><xsl:apply-templates/><xsl:text>&#10;&#xE000;&#10;</xsl:text>
  </xsl:template>

  <xsl:template match="speaker | label[@type = 'speaker']"><xsl:apply-templates/><xsl:text> </xsl:text></xsl:template>

  <!-- Figures are placeholders: only the description is text. -->
  <xsl:template match="figure"><xsl:apply-templates select="figDesc | head"/></xsl:template>

  <!-- ============================================================= -->
  <!-- Inline                                                         -->
  <!-- ============================================================= -->

  <!-- Apparatus: the reading text, not the variant. -->
  <xsl:template match="choice">
    <xsl:apply-templates select="((corr, expan, reg)[1], *[1][not(self::corr | self::expan | self::reg)])[1]/node()"/>
  </xsl:template>
  <!-- inside a <choice> only: a lone <sic> / <abbr> / <orig> is the transmitted text, there is no correction to prefer -->
  <xsl:template match="choice/sic | choice/abbr | choice/orig"/>

  <!-- Critical apparatus: the lemma is the reading text, the variant readings (<rdg>, <wit>) are not: "Si" not "SiHic".
       An <app> with no <lem> gives its first reading. -->
  <xsl:template match="app">
    <xsl:apply-templates select="(lem, rdg)[1]/node()"/>
  </xsl:template>

  <xsl:template match="note"/>

  <xsl:template match="seg[@type = 'new-citation']"/>

  <!-- == Leiden sigla == -->

  <xsl:template name="siglum">
    <xsl:param name="text" as="xs:string"/>
    <xsl:if test="$with-sigla"><xsl:value-of select="$text"/></xsl:if>
  </xsl:template>

  <!-- Lost text, restored by the editor: [ ... ]; a run of adjacent lost elements shares one pair of brackets. -->
  <xsl:template match="supplied[@reason = 'lost']">
    <xsl:if test="not(f:prev-lost(.))"><xsl:call-template name="siglum"><xsl:with-param name="text" select="'['"/></xsl:call-template></xsl:if>
    <xsl:apply-templates/>
    <xsl:if test="not(f:next-lost(.))"><xsl:call-template name="siglum"><xsl:with-param name="text" select="']'"/></xsl:call-template></xsl:if>
  </xsl:template>

  <xsl:template match="gap[@reason = 'lost']">
    <xsl:if test="$with-sigla">
      <xsl:variable name="quantity" select="if (@quantity castable as xs:integer) then xs:integer(@quantity) else ()"/>
      <xsl:if test="not(f:prev-lost(.))">[</xsl:if>
      <xsl:choose>
        <xsl:when test="@unit = 'line'"><xsl:value-of select="'lacuna' || (if ($quantity) then ': ' || $quantity || ' line' || (if ($quantity != 1) then 's' else '') else '')"/></xsl:when>
        <xsl:when test="@extent and @extent != 'unknown'"><xsl:value-of select="@extent"/></xsl:when>
        <xsl:when test="$quantity and $quantity le $max-dots"><xsl:value-of select="f:dots($quantity)"/></xsl:when>
        <xsl:when test="$quantity">&#x2026;<xsl:value-of select="$quantity"/>&#x2026;</xsl:when>
        <xsl:otherwise><xsl:text> </xsl:text></xsl:otherwise>
      </xsl:choose>
      <xsl:if test="not(f:next-lost(.))">]</xsl:if>
    </xsl:if>
  </xsl:template>

  <xsl:template match="gap[@reason = 'illegible']">
    <xsl:if test="$with-sigla">
      <xsl:variable name="quantity" select="if (@quantity castable as xs:integer) then xs:integer(@quantity) else 1"/>
      <xsl:value-of select="if ($quantity le $max-dots) then f:dots($quantity) else '&#x2026;' || $quantity || '&#x2026;'"/>
    </xsl:if>
  </xsl:template>

  <xsl:template match="gap"><xsl:if test="$with-sigla">[&#x2026;]</xsl:if></xsl:template>

  <xsl:template match="supplied">
    <xsl:call-template name="siglum"><xsl:with-param name="text" select="'&#x27E8;'"/></xsl:call-template>
    <xsl:apply-templates/>
    <xsl:call-template name="siglum"><xsl:with-param name="text" select="'&#x27E9;'"/></xsl:call-template>
  </xsl:template>

  <!-- Surplus and deleted text are not part of the reading text. -->
  <xsl:template match="surplus | del">
    <xsl:if test="$with-sigla">
      <xsl:value-of select="if (self::surplus) then '{' else '&#x27E6;'"/>
      <xsl:apply-templates/>
      <xsl:value-of select="if (self::surplus) then '}' else '&#x27E7;'"/>
    </xsl:if>
  </xsl:template>

  <xsl:template match="add">
    <xsl:call-template name="siglum"><xsl:with-param name="text" select="'&#x2E0C;'"/></xsl:call-template>
    <xsl:apply-templates/>
    <xsl:call-template name="siglum"><xsl:with-param name="text" select="'&#x2E0D;'"/></xsl:call-template>
  </xsl:template>

  <!-- ============================================================= -->
  <!-- Milestones                                                     -->
  <!-- ============================================================= -->

  <xsl:template match="pb | cb | lb | milestone | space">
    <xsl:if test="not(f:glue(.))"><xsl:text> </xsl:text></xsl:if>
  </xsl:template>

  <!-- ============================================================= -->
  <!-- Catch-all                                                      -->
  <!-- ============================================================= -->
  <xsl:template match="*" priority="-1"><xsl:apply-templates/></xsl:template>

  <!-- Source line breaks are layout: collapse white space; drop it next to a word-cutting milestone. -->
  <xsl:template match="text()">
    <xsl:variable name="t" select="replace(., '\s+', ' ')"/>
    <xsl:value-of select="
      if (not(normalize-space(.))) then (if (f:glued-left(.) or f:glued-right(.)) then '' else ' ')
      else replace(replace($t, '^ ', (if (f:glued-left(.)) then '' else ' ')), ' $', (if (f:glued-right(.)) then '' else ' '))"/>
  </xsl:template>

</xsl:stylesheet>
